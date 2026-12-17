"""sync_mirror.py, against a mirror in a local folder (file:// URLs)"""

import json

import pytest

import sync_mirror

TABLE = "whse_fish.lakes"
OTHER = "whse_fish.streams"
PARTS = "whse_basemapping.watersheds"


class Mirror:
    """A mirror folder with a manifest: put() writes a file and records its etag"""

    def __init__(self, root):
        self.root = root
        self.url = root.as_uri()
        self.tables = {}

    def put(self, table, data, partition=None):
        if partition:
            path = f"{table}/{table}/{partition}.parquet"
            entry = self.tables.setdefault(table, {"path": f"{table}/{table}/", "partitions": {}})
            entry["partitions"][partition] = {"path": path}
            entry = entry["partitions"][partition]
        else:
            path = f"{table}/{table}.parquet"
            entry = self.tables.setdefault(table, {"path": path})
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_bytes(data)
        entry.update(etag=f'"{hash(data)}"', size=len(data))
        self.write()

    def remove_partition(self, table, partition):
        del self.tables[table]["partitions"][partition]
        self.write()

    def write(self):
        manifest = {"manifest_version": 0, "tables": self.tables}
        (self.root / "manifest.json").write_text(json.dumps(manifest))


@pytest.fixture
def mirror(tmp_path):
    root = tmp_path / "mirror"
    root.mkdir()
    return Mirror(root)


def local(out, table, partition=None):
    if partition:
        return out / table / table / f"{partition}.parquet"
    return out / table / f"{table}.parquet"


def test_copies_only_changes(tmp_path, mirror):
    out = tmp_path / "out"
    mirror.put(TABLE, b"lakes v1")
    mirror.put(OTHER, b"streams v1")
    assert sync_mirror.sync(out, [TABLE], mirror.url) == {TABLE: 1}
    assert local(out, TABLE).read_bytes() == b"lakes v1"
    assert not local(out, OTHER).exists()  # only the tables asked for

    # unchanged: nothing downloaded
    assert sync_mirror.sync(out, [TABLE], mirror.url) == {TABLE: 0}
    # changed in the mirror: downloaded whole
    mirror.put(TABLE, b"lakes v2")
    assert sync_mirror.sync(out, [TABLE], mirror.url) == {TABLE: 1}
    assert local(out, TABLE).read_bytes() == b"lakes v2"
    # deleted locally: downloaded again
    local(out, TABLE).unlink()
    assert sync_mirror.sync(out, [TABLE], mirror.url) == {TABLE: 1}


def test_patterns(tmp_path, mirror):
    out = tmp_path / "out"
    mirror.put(TABLE, b"lakes")
    mirror.put(OTHER, b"streams")
    mirror.put(PARTS, b"a", partition="AAAA")
    assert sync_mirror.sync(out, ["whse_fish.*"], mirror.url) == {TABLE: 1, OTHER: 1}
    with pytest.raises(ValueError, match="no table in the mirror matches whse_nothing"):
        sync_mirror.sync(out, ["whse_nothing.*"], mirror.url)


def test_partitions(tmp_path, mirror):
    out = tmp_path / "out"
    mirror.put(PARTS, b"a1", partition="AAAA")
    mirror.put(PARTS, b"b1", partition="BBBB")
    assert sync_mirror.sync(out, [PARTS], mirror.url) == {PARTS: 2}
    # one partition changed, one removed, one added: only the changed and added ones
    # are downloaded, and the removed one is deleted
    mirror.put(PARTS, b"a2", partition="AAAA")
    mirror.remove_partition(PARTS, "BBBB")
    mirror.put(PARTS, b"c1", partition="CCCC")
    assert sync_mirror.sync(out, [PARTS], mirror.url) == {PARTS: 2}
    assert local(out, PARTS, "AAAA").read_bytes() == b"a2"
    assert not local(out, PARTS, "BBBB").exists()
    assert local(out, PARTS, "CCCC").read_bytes() == b"c1"
    state = json.loads((out / sync_mirror.STATE).read_text())
    assert sorted(state["files"]) == [
        f"{PARTS}/{PARTS}/AAAA.parquet",
        f"{PARTS}/{PARTS}/CCCC.parquet",
    ]


def test_failed_download_keeps_copy(tmp_path, mirror):
    out = tmp_path / "out"
    mirror.put(TABLE, b"lakes v1")
    sync_mirror.sync(out, [TABLE], mirror.url)
    # the manifest's size doesn't match the file: the download fails, the old copy stays
    mirror.put(TABLE, b"lakes v2")
    mirror.tables[TABLE]["size"] = 999
    mirror.write()
    with pytest.raises(OSError, match="expected 999"):
        sync_mirror.sync(out, [TABLE], mirror.url)
    assert local(out, TABLE).read_bytes() == b"lakes v1"
    assert [p.name for p in local(out, TABLE).parent.iterdir()] == [f"{TABLE}.parquet"]


def test_main(tmp_path, mirror, capsys):
    mirror.put(TABLE, b"lakes")
    sync_mirror.main([TABLE, "--out", str(tmp_path / "out"), "--mirror", mirror.url])
    assert local(tmp_path / "out", TABLE).exists()
    with pytest.raises(SystemExit):
        sync_mirror.main(["whse_nothing", "--out", str(tmp_path / "out"), "--mirror", mirror.url])
    assert "no table in the mirror matches whse_nothing" in capsys.readouterr().err


def test_exclude(tmp_path, mirror):
    out = tmp_path / "out"
    mirror.put(TABLE, b"lakes")
    mirror.put(OTHER, b"streams")
    mirror.put(PARTS, b"a", partition="AAAA")
    assert sync_mirror.sync(out, ["*"], mirror.url, exclude=["whse_fish.s*"]) == {
        TABLE: 1,
        PARTS: 1,
    }
    # excluding everything named: nothing copied, and copies already made stay
    assert sync_mirror.sync(out, [TABLE], mirror.url, exclude=["whse_fish.*"]) == {}
    assert local(out, TABLE).exists()
    # an exclude matching nothing is fine
    assert sync_mirror.sync(out, [TABLE], mirror.url, exclude=["nothing"]) == {TABLE: 0}


def test_exclude_option(tmp_path, mirror):
    mirror.put(TABLE, b"lakes")
    mirror.put(OTHER, b"streams")
    out = tmp_path / "out"
    sync_mirror.main(["*", "--out", str(out), "--mirror", mirror.url, "--exclude", "*.streams"])
    assert local(out, TABLE).exists()
    assert not local(out, OTHER).exists()


class Gdal:
    """Records the GDAL commands sync runs: fail names a table whose load fails"""

    def __init__(self):
        self.commands = []
        self.fail = None

    def __call__(self, cmd):
        self.commands.append(cmd)
        if cmd[:2] == ["ogrinfo", "--formats"]:
            return "Parquet -vector- (rov): (Geo)Parquet\n"
        if self.fail and cmd[0] == "ogr2ogr" and cmd[6].endswith(self.fail):
            raise sync_mirror.subprocess.CalledProcessError(1, cmd)
        return ""

    def loads(self):
        """(source, table loaded to, -nlt) of each ogr2ogr run, and clear"""
        loads = []
        for cmd in self.commands:
            if cmd[0] == "ogr2ogr":
                nlt = cmd[cmd.index("-nlt") + 1] if "-nlt" in cmd else None
                loads.append((cmd[4], cmd[6], nlt))
        self.commands = []
        return loads


@pytest.fixture
def gdal(monkeypatch):
    gdal = Gdal()
    monkeypatch.setattr(sync_mirror, "run", gdal)
    return gdal


def test_load(tmp_path, mirror, gdal):
    out = tmp_path / "out"
    mirror.put(TABLE, b"lakes v1")
    mirror.tables[TABLE]["geometry_types"] = ["MultiPolygon", "Polygon"]
    mirror.put(PARTS, b"a1", partition="AAAA")
    mirror.tables[PARTS]["geometry_types"] = ["MultiLineString Z"]
    mirror.put(OTHER, b"streams v1")
    sync_mirror.sync(out, ["*"], mirror.url, db="dbname=bc", file_only=["*.streams"])
    assert gdal.loads() == [
        (str(out / PARTS / PARTS), "sync_mirror_load.watersheds", "MULTILINESTRINGZ"),
        (str(local(out, TABLE)), "sync_mirror_load.lakes", "PROMOTE_TO_MULTI"),
    ]
    # unchanged: nothing loaded, and no GDAL commands but the check
    sync_mirror.sync(out, ["*"], mirror.url, db="dbname=bc", file_only=["*.streams"])
    assert gdal.loads() == []
    # one partition changed: the table is loaded again, the others aren't
    mirror.put(PARTS, b"a2", partition="AAAA")
    sync_mirror.sync(out, ["*"], mirror.url, db="dbname=bc", file_only=["*.streams"])
    assert [table for _, table, _ in gdal.loads()] == ["sync_mirror_load.watersheds"]
    # without db: copies only
    mirror.put(TABLE, b"lakes v2")
    sync_mirror.sync(out, ["*"], mirror.url)
    assert gdal.commands == []
    # copied without loading (lakes changed, streams file-only until now): both loaded on
    # the next run with db
    sync_mirror.sync(out, ["*"], mirror.url, db="dbname=bc")
    assert [table for _, table, _ in gdal.loads()] == [
        "sync_mirror_load.lakes",
        "sync_mirror_load.streams",
    ]


def test_load_swap(tmp_path, mirror, gdal):
    mirror.put(TABLE, b"lakes")
    mirror.put("codes", b"codes")
    sync_mirror.sync(tmp_path / "out", ["*"], mirror.url, db="dbname=bc")
    swaps = [cmd[-1] for cmd in gdal.commands if cmd[0] == "ogrinfo" and "-sql" in cmd]
    assert swaps == [
        (
            'BEGIN; CREATE SCHEMA IF NOT EXISTS "public"; DROP TABLE IF EXISTS "public"."codes"; '
            'ALTER TABLE "sync_mirror_load"."codes" SET SCHEMA "public"; COMMIT'
        ),
        (
            'BEGIN; CREATE SCHEMA IF NOT EXISTS "whse_fish"; DROP TABLE IF EXISTS "whse_fish"."lakes"; '
            'ALTER TABLE "sync_mirror_load"."lakes" SET SCHEMA "whse_fish"; COMMIT'
        ),
    ]


def test_failed_load(tmp_path, mirror, gdal):
    out = tmp_path / "out"
    mirror.put(TABLE, b"lakes")
    mirror.put(OTHER, b"streams")
    gdal.fail = "lakes"
    # the other tables are loaded, then the error
    with pytest.raises(sync_mirror.LoadError, match="whse_fish.lakes"):
        sync_mirror.sync(out, ["*"], mirror.url, db="dbname=bc")
    assert [table for _, table, _ in gdal.loads()] == [
        "sync_mirror_load.lakes",
        "sync_mirror_load.streams",
    ]
    # the next run loads only the failed one, though nothing was downloaded
    gdal.fail = None
    assert sync_mirror.sync(out, ["*"], mirror.url, db="dbname=bc") == {TABLE: 0, OTHER: 0}
    assert [table for _, table, _ in gdal.loads()] == ["sync_mirror_load.lakes"]


def test_no_parquet_driver(tmp_path, mirror, monkeypatch):
    mirror.put(TABLE, b"lakes")
    monkeypatch.setattr(sync_mirror, "run", lambda cmd: "GPKG -raster,vector- (rw+uv)\n")
    with pytest.raises(sync_mirror.LoadError, match="Parquet driver"):
        sync_mirror.sync(tmp_path / "out", [TABLE], mirror.url, db="")
    assert not local(tmp_path / "out", TABLE).exists()  # checked before downloading


def test_tables_file(tmp_path, mirror, gdal):
    mirror.put(TABLE, b"lakes")
    mirror.put(OTHER, b"streams")
    mirror.put(PARTS, b"a", partition="AAAA")
    tables = tmp_path / "tables.csv"
    tables.write_text(f'table,load,note\n{TABLE},T,\n  {OTHER} , FALSE ,"copy only, for now"\n')
    out = tmp_path / "out"
    args = ["--out", str(out), "--mirror", mirror.url, "--tables", str(tables)]
    assert sync_mirror.main([*args, "--db", "dbname=bc"]) is None
    assert local(out, TABLE).exists()
    assert local(out, OTHER).exists()
    assert not local(out, PARTS, "AAAA").exists()  # not named
    assert [table for _, table, _ in gdal.loads()] == ["sync_mirror_load.lakes"]
    # without --db: copies only
    mirror.put(TABLE, b"lakes v2")
    assert sync_mirror.main(args) is None
    assert gdal.commands == []
    # with tables on the command line too: both
    assert sync_mirror.main([*args, PARTS]) is None
    assert local(out, PARTS, "AAAA").exists()
    # a load failing: exit status 1
    gdal.fail = "lakes"
    assert sync_mirror.main([*args, "--db", "dbname=bc"]) == 1


@pytest.mark.parametrize(
    "text, error",
    [
        ("table,load\nwhse_fish.*,t\n", "without patterns"),
        (f"table,load\n{TABLE},no\n", "load is true or false (or T or F)"),
        (f"table,load\n{TABLE},\n", "load is true or false (or T or F)"),
        (f"table\n{TABLE}\n", "no load column"),
        (f"table,load,schema\n{TABLE},t,x\n", "unknown columns schema"),
        (f"name,load\n{TABLE},t\n", "no table column"),
        ("", "no table or load column"),
        ("table,load\n", "no tables"),
        ("table,load\n,true\n", "a row with no table"),
        (f"table,load\n{TABLE},t\n{TABLE},f\n", "named twice"),
        ("table,load\nwhse_fish.nothing,t\n", "no table in the mirror matches whse_fish.nothing"),
    ],
)
def test_tables_file_errors(tmp_path, mirror, capsys, text, error):
    mirror.put(TABLE, b"lakes")
    tables = tmp_path / "tables.csv"
    tables.write_text(text)
    out = tmp_path / "out"
    with pytest.raises(SystemExit):
        sync_mirror.main(["--out", str(out), "--mirror", mirror.url, "--tables", str(tables)])
    assert error in capsys.readouterr().err
    assert not out.exists()


def test_main_errors(tmp_path, mirror, capsys):
    args = ["--out", str(tmp_path / "out"), "--mirror", mirror.url]
    with pytest.raises(SystemExit):
        sync_mirror.main(args)
    assert "no tables" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        sync_mirror.main([*args, "--tables", str(tmp_path / "missing.csv")])
    assert "--tables:" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        sync_mirror.main([TABLE, "--mirror", mirror.url])
    assert "--out" in capsys.readouterr().err
