"""Copy tables from the bc2parquet mirror to a local folder, downloading only the files
that have changed since the last copy.

    python sync_mirror.py --out data whse_fish.pscis_assessment_svw "whse_fish.*"
    python sync_mirror.py --out data --tables tables.txt

Tables are named as in the mirror's manifest, or matched with shell-style patterns
(eg "whse_fish.*"), on the command line or in a file given with --tables: one name or
pattern per line, with # comments. At least one is needed: "*" copies every table.
Tables matching an --exclude pattern (or a line starting with ! in the file) are left
out, eg --exclude "*_codes". Copies of tables already made aren't removed. Files are written in the mirror's layout, eg
data/whse_fish.pscis_assessment_svw/whse_fish.pscis_assessment_svw.parquet, and a
partitioned table as a folder of partitions.

A file is downloaded when it isn't in the folder or its ETag in the manifest differs
from the one recorded when it was copied (in sync_mirror.json in the folder). A
changed file is downloaded whole. Partitions no longer in the mirror are removed.

Standard library only: it runs with Python 3 alone, without bc2parquet installed.
"""

import argparse
import fnmatch
import json
import logging
import os
import shutil
import sys
import tempfile
import urllib.request

MIRROR = "https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata"
STATE = "sync_mirror.json"
TIMEOUT = 60

log = logging.getLogger("sync_mirror")


def read_json(url):
    with urllib.request.urlopen(url, timeout=TIMEOUT) as r:
        return json.load(r)


def read_tables_file(path):
    """The table names and patterns in a file, one per line (# starting a comment), as
    (names, exclude): lines starting with ! are exclude patterns"""
    with open(path) as f:
        lines = [line.split("#", 1)[0].strip() for line in f]
    names = [line for line in lines if line and not line.startswith("!")]
    exclude = [line[1:].strip() for line in lines if line.startswith("!")]
    return names, exclude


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


def sync(out, names, mirror=MIRROR, exclude=()):
    """Copy the tables matching names, and not exclude, from the mirror to out. Returns
    {table: number of files downloaded}"""
    manifest = read_json(f"{mirror}/manifest.json")
    tables = select(manifest["tables"], names, exclude)
    if not tables:
        log.warning("every table named is excluded: nothing to copy")
    state_path = os.path.join(out, STATE)
    state = {}
    if os.path.exists(state_path):
        with open(state_path) as f:
            state = json.load(f)
    copied = state.setdefault("files", {})  # {path: etag}
    result = {}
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
    return result


def write_state(path, state):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".part"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2, sort_keys=True)
    os.replace(tmp, path)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Copy tables from the bc2parquet mirror, downloading only changed files"
    )
    parser.add_argument("tables", nargs="*", help='table names or patterns, eg "whse_fish.*"')
    parser.add_argument("--out", required=True, help="the local folder")
    parser.add_argument(
        "--tables",
        dest="tables_file",
        metavar="FILE",
        help="a file of table names or patterns, one per line (# for comments)",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="PATTERN",
        help="leave out tables matching this name or pattern (can be repeated)",
    )
    parser.add_argument("--mirror", default=MIRROR, help=f"the mirror's URL (default {MIRROR})")
    args = parser.parse_args(argv)
    names, exclude = list(args.tables), list(args.exclude)
    if args.tables_file:
        try:
            file_names, file_exclude = read_tables_file(args.tables_file)
        except OSError as e:
            parser.error(f"--tables: {e}")
        names += file_names
        exclude += file_exclude
    if not names:
        parser.error('no tables: name them, or give a file with --tables ("*" copies every table)')
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        sync(args.out, names, args.mirror.rstrip("/"), exclude)
    except ValueError as e:
        parser.error(str(e))


if __name__ == "__main__":
    sys.exit(main())
