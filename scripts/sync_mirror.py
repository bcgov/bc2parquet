"""Copy tables from the bc2parquet mirror to a local folder, downloading only the files
that have changed since the last copy, and optionally load them to a PostgreSQL database.

    python sync_mirror.py --out data whse_fish.pscis_assessment_svw "whse_fish.*"
    python sync_mirror.py --out data --tables tables.csv --db "host=localhost dbname=bc"

Tables are named as in the mirror's manifest, or matched with shell-style patterns
("*" copies every table), on the command line or in a CSV file given with --tables,
with a table column (exact names only), a load column (true or false, or T or F: false
copies the table without loading it), and optionally a note column, which is ignored:

    table,load,note
    whse_fish.pscis_assessment_svw,true,
    whse_basemapping.fwa_watersheds_poly,true,
    whse_basemapping.fwa_stream_networks_sp,false,too big for the database

--exclude leaves out tables matching a pattern, eg --exclude "*_codes", and --file-only
copies tables matching a pattern without loading them.

Files are written in the mirror's layout, eg
data/whse_fish.pscis_assessment_svw/whse_fish.pscis_assessment_svw.parquet, and a
partitioned table as a folder of partitions. A file is downloaded when it isn't in the
folder or its ETag in the manifest differs from the one recorded when it was copied (in
sync_mirror.json in the folder). A changed file is downloaded whole. Partitions no
longer in the mirror are removed. Copies of tables no longer named aren't removed.

With --db (a libpq connection string, "" for the PG* environment variables; keep
the password in PGPASSWORD or ~/.pgpass), each table is loaded with ogr2ogr when its
files differ from those last loaded, so a table copied earlier, or whose load failed,
is loaded on the next run. Table whse_fish.lakes is loaded to table lakes in schema
whse_fish (created if need be), and a table without a schema to public.

A table is loaded to schema sync_mirror_load, then swapped for the old one in one
transaction, so a failed load leaves the old one in place. The swap replaces the table:
grants on it are lost, and a view that depends on it stops the swap (drop the view
first, and create it again after). sync_mirror.json records the loads for one database.
ogr2ogr and ogrinfo must be on the PATH, with GDAL's Parquet driver.

Standard library only: it runs with Python 3 alone, without bc2parquet installed.
"""

import argparse
import csv
import fnmatch
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import urllib.request

MIRROR = "https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata"
STATE = "sync_mirror.json"
TIMEOUT = 60
LOAD_SCHEMA = "sync_mirror_load"  # tables are loaded here, then swapped in
FILE_ONLY = "file-only"

log = logging.getLogger("sync_mirror")


def read_json(url):
    with urllib.request.urlopen(url, timeout=TIMEOUT) as r:
        return json.load(r)


class LoadError(Exception):
    pass


def read_tables_file(path):
    """The tables in a CSV file, as (names, file_only): those with load false are copied
    but not loaded. Raises ValueError for a file that isn't as documented"""
    with open(path, newline="") as f:
        rows = csv.DictReader(f)
        missing = {"table", "load"} - set(rows.fieldnames or [])
        if missing:
            raise ValueError(f"{path}: no {' or '.join(sorted(missing, reverse=True))} column")
        unknown = set(rows.fieldnames) - {"table", "load", "note"}
        if unknown:
            raise ValueError(f"{path}: unknown columns {', '.join(sorted(unknown))}")
        names, file_only = [], []
        for row in rows:
            name = (row["table"] or "").strip()
            load = (row.get("load") or "").strip().lower()
            if not name:
                raise ValueError(f"{path}: a row with no table")
            if any(c in name for c in "*?[]"):
                raise ValueError(f"{path}: {name}: tables are named exactly, without patterns")
            if name in names:
                raise ValueError(f"{path}: {name} is named twice")
            if load not in ("true", "t", "false", "f"):
                raise ValueError(f"{path}: {name}: load is true or false (or T or F)")
            names.append(name)
            if load in ("false", "f"):
                file_only.append(name)
    if not names:
        raise ValueError(f"{path}: no tables")
    return names, file_only


def select(tables, names, exclude=()):
    """The manifest's tables named or matched by names, and not matched by an exclude
    pattern, in name order. Raises ValueError for a name that matches no table"""
    selected = set()
    for name in names:
        matched = fnmatch.filter(tables, name.lower())
        if not matched:
            raise ValueError(f"no table in the mirror matches {name}")
        selected.update(matched)
    for pattern in exclude:
        selected -= set(fnmatch.filter(selected, pattern.lower()))
    return sorted(selected)


def table_files(entry):
    """{path: (etag, size)} of a table's files: its file, or each partition's"""
    files = entry["partitions"].values() if "partitions" in entry else [entry]
    return {f["path"]: (f["etag"], f.get("size")) for f in files}


def download(url, path, size):
    """Download url to path, through a temporary file so that an interrupted download
    leaves the previous copy (if any) in place"""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), suffix=".part")
    try:
        with os.fdopen(fd, "wb") as f, urllib.request.urlopen(url, timeout=TIMEOUT) as r:
            shutil.copyfileobj(r, f, 1024 * 1024)
        if size is not None and os.path.getsize(tmp) != size:
            raise OSError(f"{url}: got {os.path.getsize(tmp)} bytes, expected {size}")
        os.replace(tmp, path)
    except BaseException:
        os.unlink(tmp)
        raise


def run(cmd):
    """Run a GDAL command, returning its output. Raises CalledProcessError"""
    return subprocess.run(cmd, check=True, stdout=subprocess.PIPE, text=True).stdout


def check_gdal():
    try:
        formats = run(["ogrinfo", "--formats"])
    except (OSError, subprocess.CalledProcessError) as e:
        raise LoadError(f"--db needs GDAL's ogrinfo and ogr2ogr: {e}") from e
    if "Parquet" not in formats:
        raise LoadError("--db needs GDAL's Parquet driver, which this ogr2ogr lacks")


def geometry_type(types):
    """ogr2ogr's -nlt for the geometry types in the manifest: the type if there's one,
    and promoted to multi for eg [MultiPolygon, Polygon]"""
    types = [t.upper().replace(" ", "") for t in types or []]
    if len(types) == 1:
        return types[0]
    if len(types) == 2 and types[0] == "MULTI" + types[1]:
        return "PROMOTE_TO_MULTI"
    return None


def load(db, table, source, geometry_types=None):
    """Load source (a file, or a folder of partitions) to table in the database: to
    schema sync_mirror_load, then swapped for the old table in one transaction"""
    schema, name = table.split(".", 1) if "." in table else ("public", table)
    nlt = geometry_type(geometry_types)
    run(
        [
            "ogr2ogr",
            "-f",
            "PostgreSQL",
            f"PG:{db}",
            source,
            "-nln",
            f"{LOAD_SCHEMA}.{name}",
            "-overwrite",
            "-doo",
            f"PRELUDE_STATEMENTS=CREATE SCHEMA IF NOT EXISTS {LOAD_SCHEMA}",
            *(["-nlt", nlt] if nlt else []),
        ]
    )
    swap = (
        f'BEGIN; CREATE SCHEMA IF NOT EXISTS "{schema}"; '
        f'DROP TABLE IF EXISTS "{schema}"."{name}"; '
        f'ALTER TABLE "{LOAD_SCHEMA}"."{name}" SET SCHEMA "{schema}"; COMMIT'
    )
    run(["ogrinfo", "-q", f"PG:{db}", "-sql", swap])


def sync(out, names, mirror=MIRROR, exclude=(), db=None, file_only=()):
    """Copy the tables matching names, and not exclude, from the mirror to out, and with
    db, load those not matching file_only to the database when their files differ from
    those loaded. Returns {table: number of files downloaded}. Raises LoadError, after
    the other tables, if a load fails"""
    manifest = read_json(f"{mirror}/manifest.json")
    tables = select(manifest["tables"], names, exclude)
    if not tables:
        log.warning("every table named is excluded: nothing to copy")
    if db is not None and tables:
        check_gdal()
    state_path = os.path.join(out, STATE)
    state = {}
    if os.path.exists(state_path):
        with open(state_path) as f:
            state = json.load(f)
    copied = state.setdefault("files", {})  # {path: etag}
    loaded = state.setdefault("loaded", {})  # {table: {path: etag} of the files loaded}
    result, failed = {}, []
    for table in tables:
        entry = manifest["tables"][table]
        if "path" not in entry:
            log.warning(f"{table}: not in the mirror yet, skipped")
            continue
        files = table_files(entry)
        n = 0
        for path, (etag, size) in sorted(files.items()):
            local = os.path.join(out, *path.split("/"))
            if copied.get(path) == etag and os.path.exists(local):
                continue
            log.info(f"downloading {path}")
            download(f"{mirror}/{path}", local, size)
            copied[path] = etag
            n += 1
            write_state(state_path, state)  # after each file, so a failed run resumes
        # partitions copied earlier and no longer in the mirror
        prefix = entry["path"] if "partitions" in entry else None
        for path in [p for p in copied if prefix and p.startswith(prefix) and p not in files]:
            log.info(f"removing {path}, no longer in the mirror")
            local = os.path.join(out, *path.split("/"))
            if os.path.exists(local):
                os.unlink(local)
            del copied[path]
            write_state(state_path, state)
        log.info(f"{table}: {n} of {len(files)} files downloaded")
        result[table] = n
        current = {path: etag for path, (etag, _) in files.items()}
        if db is None or any(fnmatch.fnmatch(table, p.lower()) for p in file_only):
            continue
        if loaded.get(table) == current:
            continue
        log.info(f"{table}: loading to the database")
        try:
            source = os.path.join(os.path.abspath(out), *entry["path"].rstrip("/").split("/"))
            load(db, table, source, entry.get("geometry_types"))
        except (OSError, subprocess.CalledProcessError) as e:
            # not the command, which has the connection string
            why = f"{e.cmd[0]} exit status {e.returncode}" if hasattr(e, "cmd") else e
            log.error(f"{table}: load failed ({why}), the database's table is unchanged")
            failed.append(table)
            continue
        loaded[table] = current
        write_state(state_path, state)
    if failed:
        raise LoadError(f"loads failed, to retry on the next run: {', '.join(failed)}")
    return result


def write_state(path, state):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".part"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2, sort_keys=True)
    os.replace(tmp, path)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Copy tables from the bc2parquet mirror, downloading only changed files, "
        "and optionally load them to PostgreSQL"
    )
    parser.add_argument("tables", nargs="*", help='table names or patterns, eg "whse_fish.*"')
    parser.add_argument(
        "--tables",
        dest="tables_file",
        metavar="FILE",
        help="a CSV file of tables, with table, load and note columns",
    )
    parser.add_argument("--out", required=True, help="the local folder")
    parser.add_argument(
        "--db",
        metavar="DSN",
        help='load the tables to this PostgreSQL database (libpq connection string; "" for '
        "the PG* environment variables)",
    )
    parser.add_argument("--mirror", default=MIRROR, help=f"the mirror's URL (default {MIRROR})")
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="PATTERN",
        help="leave out tables matching this name or pattern (can be repeated)",
    )
    parser.add_argument(
        "--file-only",
        action="append",
        default=[],
        metavar="PATTERN",
        help="copy, but don't load, tables matching this name or pattern (can be repeated)",
    )
    args = parser.parse_args(argv)
    names, file_only = list(args.tables), list(args.file_only)
    if args.tables_file:
        try:
            file_names, file_file_only = read_tables_file(args.tables_file)
        except OSError as e:
            parser.error(f"--tables: {e}")
        except ValueError as e:
            parser.error(str(e))
        names += file_names
        file_only += file_file_only
    if not names:
        parser.error('no tables: name them, or give a file with --tables ("*" copies every table)')
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        sync(args.out, names, args.mirror.rstrip("/"), args.exclude, args.db, file_only)
    except ValueError as e:
        parser.error(str(e))
    except LoadError as e:
        log.error(str(e))
        return 1


if __name__ == "__main__":
    sys.exit(main())
