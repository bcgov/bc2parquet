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


def test_tables_file(tmp_path, mirror, capsys):
    mirror.put(TABLE, b"lakes")
    mirror.put(OTHER, b"streams")
    mirror.put(PARTS, b"a", partition="AAAA")
    tables = tmp_path / "tables.txt"
    tables.write_text(f"# the lakes\n{TABLE}  # a comment\n\n")
    out = tmp_path / "out"
    args = ["--out", str(out), "--mirror", mirror.url]
    sync_mirror.main([*args, "--tables", str(tables)])
    assert local(out, TABLE).exists()
    assert not local(out, OTHER).exists()
    # with tables on the command line too: both
    sync_mirror.main([*args, "--tables", str(tables), PARTS])
    assert local(out, PARTS, "AAAA").exists()
    # neither: an error, nothing downloaded
    with pytest.raises(SystemExit):
        sync_mirror.main(args)
    assert "no tables" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        sync_mirror.main([*args, "--tables", str(tmp_path / "missing.txt")])
    assert "--tables:" in capsys.readouterr().err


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


def test_exclude_options(tmp_path, mirror):
    mirror.put(TABLE, b"lakes")
    mirror.put(OTHER, b"streams")
    mirror.put(PARTS, b"a", partition="AAAA")
    tables = tmp_path / "tables.txt"
    tables.write_text("*\n! whse_fish.streams  # not these\n")
    out = tmp_path / "out"
    args = ["--out", str(out), "--mirror", mirror.url]
    sync_mirror.main([*args, "--tables", str(tables), "--exclude", "whse_basemapping.*"])
    assert local(out, TABLE).exists()
    assert not local(out, OTHER).exists()
    assert not local(out, PARTS, "AAAA").exists()
