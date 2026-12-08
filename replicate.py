"""Replicate the tables listed in replication.toml to a GeoParquet mirror.

For each table that is due (per its schedule and the last check recorded in the
destination's manifest.json; a "manual" table only when named with --tables, after its
initial load):

1. download the whole table with bcdata.to_parquet to a temp file
2. compare its content_hash, and its catalogue metadata (description, comments,
   column descriptions, catalogue record), with the file at the destination
   (footer only)
3. unchanged: record the check in manifest.json
4. only the catalogue metadata changed: add a "metadata" row to the table's change
   log and upload the new file (no diff: the records are the same)
5. changed (or not yet replicated): diff the previous and new files with
   fit_changedetector, add a row to the table's change log, upload the new file,
   then record the check and describe the new file in manifest.json

    python replicate.py --dest s3://bucket/prefix [--tables a,b] [--force]

The destination is --dest, or the BC2PARQUET_DEST environment variable: an
object store URL (s3://bucket/prefix, az://container/prefix, gs://bucket/prefix) or
a local folder. Files are transferred with obstore. Credentials and endpoints come
from the standard environment variables of each service, eg AWS_ACCESS_KEY_ID,
AWS_SECRET_ACCESS_KEY and AWS_ENDPOINT_URL for S3 (plus AWS_ALLOW_HTTP=true for a
plain http endpoint), or AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY
for Azure.

See README.md (in this folder) for the destination layout and the schema of the
files written.

Exit codes:
    0  every due table was checked
    1  one or more tables failed (listed in the log, and in --report and
       --failed-tables if given)

With --validate, the script checks replication.toml against the live WFS instead
(every table is available, every hash_columns / exclude_columns column exists). With
--manifest, file sources unchanged since replication last read them aren't read:

    python replicate.py --validate [--manifest URL] [--report report.md]

    0  the config is valid
    3  problems found (listed in the log, and in --report if given)
    other  the check itself failed (eg the services could not be reached)
"""

import argparse
import collections
import hashlib
import io
import json
import logging
import math
import os
import re
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from functools import cache
from pathlib import Path
from zoneinfo import ZoneInfo

import bcdata
import duckdb
import geopandas
import numpy
import pandas
import pyarrow
import pyarrow.parquet as pq
import shapely
from bcdata.parquet import ZSTD_LEVEL, DownloadCheckError

import filesource

try:
    import obstore
    from obstore.store import LocalStore, from_url
except ImportError:  # --validate runs without the replicate group
    obstore = None

LOG_FORMAT = "%(asctime)s:%(levelname)s:%(name)s: %(message)s"
log = logging.getLogger("replicate")

CONFIG_PATH = Path(__file__).resolve().parent / "replication.toml"
DEST_ENV = "BC2PARQUET_DEST"

# the change log is compressed as bcdata.to_parquet compresses the mirror files
PARQUET_COMPRESSION = {"compression": "zstd", "compression_level": ZSTD_LEVEL}

# the mirror's index of tables, also the script's state (last check of each table)
MANIFEST = "manifest.json"
# the mirror's layout (layout.json) and the schemas of its files, published at the
# same path in the mirror. v0 while in alpha (as MANIFEST_VERSION): v1 at the first
# release tag
SCHEMA_DIR = ("schema", "v0")
SCHEMA_PATH = Path(__file__).resolve().parent.joinpath(*SCHEMA_DIR)
LAYOUT_PATH = SCHEMA_PATH / "layout.json"
MANIFEST_SCHEMA_PATH = SCHEMA_PATH / "manifest.schema.json"
CHANGES_SCHEMA = "changes.schema.json"
CHANGES_SCHEMA_PATH = SCHEMA_PATH / CHANGES_SCHEMA
MANIFEST_VERSION = 0  # alpha: 1 at the first release tag

# Content-Type of uploaded files, by extension (object stores default to
# application/octet-stream, which browsers download rather than display)
CONTENT_TYPES = {".json": "application/json", ".parquet": "application/vnd.apache.parquet"}
# order of a table's fields in the manifest: what it is, its mirror file, its
# replication state, then a partitioned table's partitions
MANIFEST_FIELDS = (
    "title",
    "catalogue_url",
    "license",
    "publisher",
    "source_url",
    "path",
    "size",
    "etag",
    "changes",
    "feature_count",
    "geometry_types",
    "bbox",
    "primary_key",
    "schema_hash",
    "content_hash",
    "downloaded",
    "replication",
    "partitions",  # partitioned tables
)
# a table's replication state, under "replication" in the manifest (other fields
# describe the table and its files). The script works on entries with these fields
# beside the others: read_manifest and write_manifest move them
STATE_FIELDS = (
    "replicated",
    "status",
    "checked",
    "changed",
    "last_failure",
    "source_checked",  # file sources
)

# --validate: distinct from the exit code of an unhandled exception (1), so CI can
# tell "config needs fixing" apart from "the check could not run"
EXIT_PROBLEMS_FOUND = 3

# a table's schedule: how long after a check it is due again. A "manual" table is
# due only for its initial load, then when a run names it (--tables): never in a run
# of all tables, even with --force, as a large WFS table would be downloaded whole
SCHEDULES = {
    "daily": timedelta(days=1),
    "weekly": timedelta(days=7),
    "monthly": timedelta(days=30),
    "quarterly": timedelta(days=91),
    "manual": None,
}
# scheduled runs start at about the same time each day, so a table checked a little
# after the start of one run is still due at the start of the run one interval later
SCHEDULE_TOLERANCE = timedelta(hours=12)
# a weekly or monthly table may have a day (a day of the week, or of the month): it's
# then due if not checked since that day began, in this time zone, whenever its last
# check was
SCHEDULE_TIMEZONE = ZoneInfo("America/Vancouver")
WEEKDAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]

# the fields a table's entry in replication.toml may have (load_config rejects
# others). The first six apply to every table; the rest are SOURCE_FIELDS, plus
# "source" itself, whose presence makes the table a file source
FIELDS = {
    "schedule",
    "day",
    "hash_columns",
    "exclude_columns",
    "allow_duplicates",
    "rekey",
    # file sources (see filesource.py)
    "source",
    "source_table",
    "source_password",
    "primary_key",
    "columns",
    "column_types",
    "partition_tables",
    "catalogue",
}
# fields that only file sources have (a subset of FIELDS)
SOURCE_FIELDS = {
    "catalogue",
    "source_table",
    "source_password",
    "primary_key",
    "columns",
    "column_types",
    "partition_tables",
}
GEOMETRY_COLUMN = "geometry"
# names of the generated key column, in the diff only: the values
# of the key columns as a JSON array (eg ["W0010","D",9]), or, for a key that includes
# the geometry, a fit_changedetector hash
VALUE_KEY = "_bcdata_key"
HASH_KEY = "_bcdata_hash_key"


def generated_key_column(columns):
    """The generated key column for a key made of these columns"""
    return HASH_KEY if GEOMETRY_COLUMN in columns else VALUE_KEY


class ConfigError(ValueError):
    """replication.toml is invalid"""


class DuplicateKeyError(ValueError):
    """A generated key is not unique, and the table does not allow duplicates"""


class RekeyError(ValueError):
    """A table's key changed since its last change log row, and rekey is not set"""


class PartialUploadError(RuntimeError):
    """A failed run logged a partitioned table's change but didn't upload all its
    partitions, and the source has changed since, so the upload can't be finished"""


class CatalogueMissingError(RuntimeError):
    """A changed download has no catalogue metadata, but the mirror file has"""


@dataclass(frozen=True)
class KeyConfig:
    """How records of a table are matched between files"""

    column: str  # key column: the primary key, or VALUE_KEY / HASH_KEY when generated
    hash_columns: list | None = None  # columns hashed to generate the key
    allow_duplicates: bool = False  # generated keys only


# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------


def _check_columns(table, name, columns):
    if (
        not isinstance(columns, list)
        or not columns
        or not all(isinstance(c, str) and c.strip() for c in columns)
    ):
        raise ConfigError(f"{table}: {name} must be a list of column names")
    if any(c != c.lower() for c in columns):
        raise ConfigError(f"{table}: {name} must be lowercase")
    if len(set(columns)) != len(columns):
        raise ConfigError(f"{table}: {name} has duplicates")


def load_config(text=None, table_metadata=None):
    """Parse and validate replication config, returning {table: {field: value}}.

    Reads replication.toml unless toml text is provided. Keys come from
    table_metadata (default: bcdata.table_metadata): each table needs either a
    primary_key there or hash_columns here, not both.
    """
    if text is None:
        text = CONFIG_PATH.read_text(encoding="utf-8")
    if table_metadata is None:
        table_metadata = bcdata.table_metadata
    tables = tomllib.loads(text)
    for table, fields in tables.items():
        if table != table.lower():
            raise ConfigError(f"Table names must be lowercase: {table}")
        if not isinstance(fields, dict):
            raise ConfigError(f'{table} must be a table of fields, eg ["{table}"]')
        unknown = set(fields) - FIELDS
        if unknown:
            raise ConfigError(f"Unknown field(s) for {table}: {sorted(unknown)}")
        if fields.get("schedule") not in SCHEDULES:
            raise ConfigError(
                f"{table}: schedule must be one of {list(SCHEDULES)}, "
                f"got {fields.get('schedule')!r}"
            )
        if "day" in fields:
            _check_day(table, fields)
        if not isinstance(fields.get("rekey", False), bool):
            raise ConfigError(f"{table}: rekey must be true or false")
        if "source" in fields:
            primary_key = _check_source_fields(table, fields)
        else:
            other = sorted(SOURCE_FIELDS & set(fields))
            if other:
                raise ConfigError(f"{table}: {other} apply only to file sources (with source)")
            primary_key = table_metadata.get(table, {}).get("primary_key")
        where = "here" if "source" in fields else "in table_metadata.toml"
        hash_columns = fields.get("hash_columns")
        if hash_columns is not None:
            if primary_key:
                raise ConfigError(
                    f"{table}: has primary_key {primary_key} {where}, remove hash_columns"
                )
            _check_columns(table, "hash_columns", hash_columns)
        elif not primary_key:
            raise ConfigError(
                f"{table}: no primary_key {where}, add hash_columns "
                "to generate a key for change detection"
            )
        exclude_columns = fields.get("exclude_columns")
        if exclude_columns is not None:
            _check_columns(table, "exclude_columns", exclude_columns)
            if primary_key in exclude_columns:
                raise ConfigError(f"{table}: exclude_columns can't include the primary key")
            both = sorted(set(exclude_columns) & set(hash_columns or []))
            if both:
                raise ConfigError(
                    f"{table}: columns in both hash_columns and exclude_columns: {both}"
                )
            if GEOMETRY_COLUMN in exclude_columns:
                raise ConfigError(f"{table}: exclude_columns can't include the geometry")
            if "columns" in fields:
                raise ConfigError(f"{table}: give columns or exclude_columns, not both")
        if "allow_duplicates" in fields:
            if not isinstance(fields["allow_duplicates"], bool):
                raise ConfigError(f"{table}: allow_duplicates must be true or false")
            if hash_columns is None:
                # a duplicated primary key already fails the download
                raise ConfigError(f"{table}: allow_duplicates applies only with hash_columns")
        selected = fields.get("columns")
        if selected is not None:
            needed = [primary_key] if primary_key else []
            needed += [c for c in hash_columns or [] if c != "geometry"]
            missing = [c for c in needed if c not in selected]
            if missing:
                raise ConfigError(f"{table}: columns must include {missing}")
    # tables sharing a source are checked together, from one download
    schedules = {}
    for table, fields in tables.items():
        if "source" in fields:
            schedule = fields["schedule"]
            if "day" in fields:
                schedule += f" ({fields['day']})"
            schedules.setdefault(fields["source"], {})[table] = schedule
    for source, by_table in schedules.items():
        if len(set(by_table.values())) > 1:
            raise ConfigError(f"tables with source {source} must share a schedule: {by_table}")
    return tables


def _check_day(table, fields):
    """Check a table's day: a day of the week for a weekly table, 1 to 28 for a
    monthly one"""
    day = fields["day"]
    if fields["schedule"] == "weekly":
        if day not in WEEKDAYS:
            raise ConfigError(f"{table}: day must be a day of the week (eg monday), got {day!r}")
    elif fields["schedule"] == "monthly":
        # 28 at most, so every month has the day
        if type(day) is not int or not 1 <= day <= 28:
            raise ConfigError(f"{table}: day must be a day of the month, 1 to 28, got {day!r}")
    else:
        raise ConfigError(f"{table}: day applies only to weekly and monthly schedules")


def _check_source_fields(table, fields):
    """Check a file source's fields, returning its primary key (or None)"""
    source = fields["source"]
    if not isinstance(source, str) or not source.startswith(
        ("https://", "http://", "/", "file://")
    ):
        raise ConfigError(f"{table}: source must be a URL or an absolute path to a zip file")
    for name in ("source_table", "source_password", "primary_key", "catalogue"):
        value = fields.get(name)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ConfigError(f"{table}: {name} must be a string")
    for name in ("primary_key", "catalogue"):
        value = fields.get(name)
        if value is not None and value != value.lower():
            raise ConfigError(f"{table}: {name} must be lowercase")
    primary_key = fields.get("primary_key")
    if "columns" in fields:
        _check_columns(table, "columns", fields["columns"])
        if GEOMETRY_COLUMN in fields["columns"]:
            raise ConfigError(f"{table}: columns lists attributes only, not the geometry")
    column_types = fields.get("column_types")
    if column_types is not None:
        if not isinstance(column_types, dict) or not column_types:
            raise ConfigError(f'{table}: column_types must be a table, eg {{ id = "int32" }}')
        for column, type_name in column_types.items():
            if column != column.lower() or column == GEOMETRY_COLUMN:
                raise ConfigError(
                    f"{table}: column_types: {column!r} must be a lowercase attribute"
                )
            if not isinstance(type_name, str):
                raise ConfigError(f"{table}: column_types: {column} must be a type name")
            try:
                filesource.arrow_type(type_name)
            except ValueError as e:
                raise ConfigError(f"{table}: column_types: {column}: {e}") from e
            if "columns" in fields and column not in fields["columns"]:
                raise ConfigError(f"{table}: column_types: {column} is not in columns")
    pattern = fields.get("partition_tables")
    if pattern is not None:
        if not isinstance(pattern, str) or not pattern.strip():
            raise ConfigError(f"{table}: partition_tables must be a regular expression")
        try:
            re.compile(pattern)
        except re.error as e:
            raise ConfigError(f"{table}: partition_tables: {e}") from e
        if "source_table" in fields:
            raise ConfigError(f"{table}: give partition_tables or source_table, not both")
    return primary_key


def source_table(table, fields):
    """The table's name in its file source: source_table, or the table's own name
    (without any schema) - matched case-insensitively"""
    return fields.get("source_table") or table.split(".")[-1]


def partition_names(fields, source_tables):
    """The source tables that are a partitioned table's partitions (partition_tables
    matches the whole name, case-sensitively), sorted"""
    pattern = re.compile(fields["partition_tables"])
    return sorted(t for t in source_tables if pattern.fullmatch(t))


def key_config(table, fields, table_metadata=None):
    """Return the KeyConfig of a configured table"""
    if table_metadata is None:
        table_metadata = bcdata.table_metadata
    if fields.get("hash_columns"):
        columns = list(fields["hash_columns"])
        return KeyConfig(
            generated_key_column(columns), columns, fields.get("allow_duplicates", False)
        )
    if "source" in fields:
        return KeyConfig(fields["primary_key"])
    return KeyConfig(table_metadata[table]["primary_key"])


def find_config_problems(text=None, table_metadata=None, wfs=None, manifest=None):
    """Check the replication config against the live WFS.

    Returns a list of (table, problem description): the config is invalid (see
    load_config), a table is not available via WFS, or a hash_columns /
    exclude_columns column is not in the table. wfs: a bcdata.wfs.BCWFS (default: a
    new one). manifest: see find_source_problems.
    """
    try:
        config = load_config(text, table_metadata)
    except ConfigError as e:
        return [("replication.toml", str(e))]
    problems = find_source_problems(config, manifest)
    wfs_tables = {t: f for t, f in config.items() if "source" not in f}
    if not wfs_tables:
        return problems
    wfs = wfs or bcdata.wfs.BCWFS()
    available = {t.lower() for t in wfs.list_tables()}
    # _get_schemas describes many tables per request, rather than one request per table
    schemas = wfs._get_schemas(sorted(t.upper() for t in wfs_tables if t in available))
    for table, fields in sorted(wfs_tables.items()):
        if table not in available:
            problems.append((table, "table not available via WFS"))
            continue
        # mirror files have lowercase column names, and a "geometry" column
        columns = {c.lower() for c in schemas[table.upper()]["properties"]}
        columns.add(GEOMETRY_COLUMN)
        for name in ("hash_columns", "exclude_columns"):
            for column in fields.get(name, []):
                if column not in columns:
                    problems.append((table, f"{name} `{column}` not found in table"))
    return problems


def find_source_problems(config, manifest=None):
    """Check the file sources' tables and columns, reading each source in place (only
    its directory and table definitions are downloaded). Encrypted sources (with
    source_password) are only checked to exist (their tables can't be read without
    extracting them).

    manifest: the mirror's manifest (read_manifest), to check only the tables whose
    source or options changed since replication last read them (source_checked).
    Reading a source in place takes many requests, and the object storage most
    sources are on refuses connections from GitHub runners after many requests
    """
    problems = []
    by_source = {}
    for table, fields in config.items():
        if "source" in fields:
            by_source.setdefault(fields["source"], []).append(table)
    entries = (manifest or {}).get("tables", {})
    for source, tables in sorted(by_source.items()):
        if manifest is not None:
            try:
                info = filesource.source_info(source)
            except Exception as e:  # noqa: BLE001 - reported as a problem with each table
                for table in tables:
                    problems.append((table, f"source {source} can't be read: {e}"))
                continue
            tables = [t for t in tables if not _checked(config[t], entries.get(t), info)]
            if not tables:
                log.info(f"{source}: unchanged since replicated, not read")
                continue
        try:
            path = filesource.remote_gdal_path(source)
        except Exception as e:  # noqa: BLE001 - reported as a problem with each table
            for table in tables:
                problems.append((table, f"source {source} can't be read: {e}"))
            continue
        if any("source_password" in config[table] for table in tables):
            continue
        for table in sorted(tables):
            fields = config[table]
            name = source_table(table, fields)
            if "partition_tables" in fields:
                # every partition has the same columns: check the first
                try:
                    names = partition_names(fields, filesource.list_tables(path))
                except Exception as e:  # noqa: BLE001
                    problems.append((table, f"source {source} can't be read: {e}"))
                    continue
                if not names:
                    problems.append(
                        (table, f"no tables in {source} match `{fields['partition_tables']}`")
                    )
                    continue
                name = names[0]
            try:
                columns, spatial = filesource.table_columns(path, name)
            except Exception as e:  # noqa: BLE001
                problems.append((table, f"table not found in {source}: {e}"))
                continue
            if spatial:
                columns = {**columns, GEOMETRY_COLUMN: GEOMETRY_COLUMN}
            names = [*fields.get("columns", []), *filter(None, [fields.get("primary_key")])]
            for name in ("hash_columns", "exclude_columns"):
                names += fields.get(name, [])
            names += list(fields.get("column_types", {}))
            for column in dict.fromkeys(names):
                if column not in columns:
                    problems.append((table, f"column `{column}` not found in {source}"))
    for table, fields in sorted(config.items()):
        name = fields.get("catalogue")
        if name is None:
            continue
        try:
            definition = bcdata.bcdc.get_table_definition(name.upper())
        except Exception as e:  # noqa: BLE001
            problems.append((table, f"catalogue `{name}`: {e}"))
            continue
        if not definition.get("catalogue"):
            problems.append((table, f"catalogue `{name}`: no BC Data Catalogue record"))
    return problems


def is_due(fields, entry, now):
    """True if the table has never been checked, or (a scheduled table) its last
    successful check is older than its schedule: before its day last began, if it has
    one"""
    if not entry or not entry.get("checked"):
        return True
    if fields["schedule"] == "manual":
        return False
    checked = datetime.fromisoformat(entry["checked"])
    if "day" in fields:
        return checked < day_start(fields, now)
    return now >= checked + SCHEDULES[fields["schedule"]] - SCHEDULE_TOLERANCE


def day_start(fields, now):
    """The start (midnight in SCHEDULE_TIMEZONE) of the most recent occurrence of a
    table's day, at or before now"""
    today = now.astimezone(SCHEDULE_TIMEZONE).date()
    day = fields["day"]
    if fields["schedule"] == "weekly":
        date = today - timedelta(days=(today.weekday() - WEEKDAYS.index(day)) % 7)
    elif today.day >= day:
        date = today.replace(day=day)
    else:
        # last month's
        date = (today.replace(day=1) - timedelta(days=1)).replace(day=day)
    return datetime.combine(date, time(), tzinfo=SCHEDULE_TIMEZONE)


# ---------------------------------------------------------------------------
# destination
# ---------------------------------------------------------------------------


class Destination:
    """The mirror location: an object store URL (s3://..., az://..., gs://...) or a
    local folder. Paths within it are given as parts, eg (table, "changes.parquet")

    store: an obstore store to use instead of one built from uri (eg a MemoryStore)
    """

    def __init__(self, uri, store=None):
        if obstore is None:
            raise ImportError("obstore is required: uv sync")
        self.uri = uri.rstrip("/")
        if store is None:
            if self.uri.startswith("file://"):
                store = from_url(self.uri, mkdir=True)
            elif "://" in self.uri:
                store = from_url(self.uri)
            else:
                store = LocalStore(os.path.abspath(self.uri), mkdir=True)
        self.store = store

    @staticmethod
    def key(*parts):
        return "/".join(parts)

    def url(self, *parts):
        return "/".join([self.uri, *parts])

    def exists(self, *parts):
        try:
            obstore.head(self.store, self.key(*parts))
        except FileNotFoundError:
            return False
        return True

    def read_footer(self, *parts):
        """(parquet FileMetaData, obstore head result) of a parquet file, or None if
        there is no file.

        Reads only the footer: a parquet file ends with the footer, its length (4
        bytes, little endian) and the magic bytes PAR1.
        """
        key = self.key(*parts)
        try:
            head = obstore.head(self.store, key)
        except FileNotFoundError:
            return None
        size = head["size"]
        if size < 12:  # the magic bytes at both ends, and the footer length
            raise ValueError(f"{self.url(*parts)} is not a parquet file")
        tail = bytes(obstore.get_range(self.store, key, start=size - 8, end=size))
        length = int.from_bytes(tail[:4], "little")
        if tail[4:] != b"PAR1" or length > size - 12:
            raise ValueError(f"{self.url(*parts)} is not a parquet file")
        footer = bytes(obstore.get_range(self.store, key, start=size - 8 - length, end=size - 8))
        return pq.read_metadata(io.BytesIO(b"PAR1" + footer + tail)), head

    def list(self, *parts):
        """[obstore ObjectMeta (path, size, e_tag, ...)] of the objects under a folder"""
        prefix = self.key(*parts) + "/"
        return [meta for chunk in obstore.list(self.store, prefix) for meta in chunk]

    def read_bcdata_metadata(self, *parts):
        """bcdata footer metadata of a parquet file, or None if there is no file"""
        found = self.read_footer(*parts)
        return read_bcdata_metadata(found[0]) if found else None

    def delete(self, *parts):
        obstore.delete(self.store, self.key(*parts))

    def download(self, local_path, *parts):
        result = obstore.get(self.store, self.key(*parts))
        with open(local_path, "wb") as f:
            f.writelines(result)

    def put(self, data, *parts):
        """Write data (bytes or a local Path) with its Content-Type, returning
        obstore's put result (with its e_tag). Multipart for files over 5 MB"""
        key = self.key(*parts)
        content_type = CONTENT_TYPES.get(Path(key).suffix)
        # a local folder has no attributes (LocalStore refuses them)
        if content_type is None or isinstance(self.store, LocalStore):
            return obstore.put(self.store, key, data)
        return obstore.put(self.store, key, data, attributes={"Content-Type": content_type})

    def upload(self, local_path, *parts):
        """Upload a local file, returning obstore's put result (with its e_tag)"""
        return self.put(Path(local_path), *parts)

    def read_bytes(self, *parts):
        return bytes(obstore.get(self.store, self.key(*parts)).bytes())

    def read_json(self, *parts):
        try:
            return json.loads(self.read_bytes(*parts).decode("utf-8"))
        except FileNotFoundError:
            return {}

    def write_json(self, data, *parts, sort_keys=True):
        text = json.dumps(data, indent=2, sort_keys=sort_keys) + "\n"
        self.put(text.encode("utf-8"), *parts)


def read_bcdata_metadata(source):
    """The "bcdata" footer metadata describing a mirror file (written by
    bcdata.to_parquet, or filesource.to_parquet). source: a path, a file-like
    object, or a pyarrow FileMetaData"""
    if not isinstance(source, pq.FileMetaData):
        source = pq.read_metadata(source)
    raw = (source.metadata or {}).get(b"bcdata")
    if raw is None:
        raise ValueError("parquet file has no bcdata metadata")
    return json.loads(raw)


def mirror_parts(table):
    """Path of a table's mirror file in the destination"""
    return (table, f"{table}.parquet")


def change_log_parts(table):
    return (table, "changes.parquet")


def change_summary_parts(table):
    return (table, "changes.json")


# ---------------------------------------------------------------------------
# change detection
# ---------------------------------------------------------------------------


def _type_name(arrow_type):
    if isinstance(arrow_type, pyarrow.ExtensionType):
        return "geometry"
    return str(arrow_type)


def schema_changes(path_a, path_b):
    """Columns added, removed and retyped between two parquet files"""
    a = {f.name: _type_name(f.type) for f in pq.read_schema(path_a)}
    b = {f.name: _type_name(f.type) for f in pq.read_schema(path_b)}
    return {
        "added": [c for c in b if c not in a],
        "removed": [c for c in a if c not in b],
        "retyped": {c: [a[c], b[c]] for c in a if c in b and a[c] != b[c]},
    }


def is_spatial(path):
    """Whether a mirror file has a geometry (GeoParquet "geo" metadata)"""
    return b"geo" in (pq.read_metadata(path).metadata or {})


def read_snapshot(path):
    """Read a mirror file for fit_changedetector.

    Integer columns are read as pandas nullable integers (geopandas would read an
    integer column with nulls as float64, so its type would depend on whether the
    download had nulls), and string columns as the "string" dtype. A table without
    a geometry (eg a code table) gets an empty one, as fit_changedetector compares
    GeoDataFrames.
    """
    if is_spatial(path):
        df = geopandas.read_parquet(path)
    else:
        df = pandas.read_parquet(path)
        df = geopandas.GeoDataFrame(
            df,
            geometry=geopandas.GeoSeries([None] * len(df), index=df.index),
            crs=f"EPSG:{filesource.SRID}",
        )
    for f in pq.read_schema(path):
        if pyarrow.types.is_integer(f.type):
            df[f.name] = df[f.name].astype("Int64")
        elif pyarrow.types.is_string(f.type) or pyarrow.types.is_large_string(f.type):
            df[f.name] = df[f.name].astype("string")
    return df


def harmonize_types(df_a, df_b):
    """Make common columns comparable, returning the columns that can't be compared.

    bcdata infers integer vs float per download (a numeric column is written as
    int64 only if every value is whole), so a column can be int64 in one file and
    double in the next. Cast both to Float64 so values compare (and hash) the same.
    Columns whose types differ in any other way are returned, to be ignored.
    """
    incomparable = []
    for c in df_a.columns.intersection(df_b.columns):
        if c == GEOMETRY_COLUMN or df_a[c].dtype == df_b[c].dtype:
            continue
        if pandas.api.types.is_numeric_dtype(df_a[c]) and pandas.api.types.is_numeric_dtype(
            df_b[c]
        ):
            df_a[c] = df_a[c].astype("Float64")
            df_b[c] = df_b[c].astype("Float64")
        else:
            incomparable.append(c)
    return incomparable


def count_duplicates(path, hash_columns):
    """Number of records whose hash_columns values repeat an earlier record's, in a
    file or a list of files (read as one table).

    A quick check of every download (fit_changedetector only hashes when a file has
    changed). Values are compared as stored, so geometries that differ by less than
    fit_changedetector's hashing precision count as distinct here.
    """
    columns = ", ".join(f'"{c}"' for c in hash_columns)
    # SELECT DISTINCT, not count(DISTINCT col): count skips nulls, so with one column
    # every null would count as a duplicate. DISTINCT treats nulls as equal, like
    # fit_changedetector's keys
    with duckdb.connect() as con:
        return con.sql(
            f"SELECT (SELECT count(*) FROM read_parquet($1)) - "
            f"(SELECT count(*) FROM (SELECT DISTINCT {columns} FROM read_parquet($1)))",
            params=[[str(p) for p in path] if isinstance(path, list) else str(path)],
        ).fetchall()[0][0]


def _hash_text(series):
    """A numeric column as text for hashing, the same whatever type bcdata inferred.

    fit_changedetector hashes str() of each value, after pandas has converted the
    row to a common type, so int64 1 and double 1.0 would hash differently, and an
    integer could hash as "1.0" next to a double. Whole numbers are written as
    integers ("1"), others as Python writes floats ("2.5").
    """
    if pandas.api.types.is_bool_dtype(series):
        return series.astype("string")
    if pandas.api.types.is_integer_dtype(series):
        return series.astype("Int64").astype("string")
    values = series.astype("Float64")
    whole = ((values == values.round()) & (values.abs() < 1e18)).fillna(False)
    text = values.astype("string")
    text[whole] = values[whole].astype("Int64").astype("string")
    return text


def _key_values(series):
    """Values of a key column as JSON values, the same whatever type bcdata inferred:
    whole numbers as integers (1, not 1.0), dates and times as ISO strings, nulls as
    None (written null)"""
    if pandas.api.types.is_bool_dtype(series):
        return [None if pandas.isna(v) else bool(v) for v in series]
    if pandas.api.types.is_numeric_dtype(series):
        values = series.astype("Float64")
        whole = ((values == values.round()) & (values.abs() < 1e18)).fillna(False)
        return [
            None if pandas.isna(v) else int(v) if w else float(v)
            for v, w in zip(values, whole, strict=True)
        ]
    if pandas.api.types.is_datetime64_any_dtype(series):
        return [None if pandas.isna(v) else v.isoformat() for v in series]
    return [
        None
        if v is None or (isinstance(v, float) and pandas.isna(v)) or v is pandas.NA
        else v.isoformat()
        if hasattr(v, "isoformat")
        else str(v)
        for v in series
    ]


def add_value_key(df, columns, allow_duplicates):
    """Add VALUE_KEY: each record's key column values as a compact JSON array, eg
    ["W0010","D",9] - readable, unambiguous whatever the values (unlike joining them
    with a delimiter), and the same as DuckDB's json_array() of the columns"""
    values = [_key_values(df[c]) for c in columns]
    keys = [
        json.dumps(list(row), separators=(",", ":"), ensure_ascii=False)
        for row in zip(*values, strict=True)
    ]
    df = df.assign(**{VALUE_KEY: keys})
    n_duplicated = int(df[VALUE_KEY].duplicated().sum())
    if n_duplicated and not allow_duplicates:
        raise ValueError(
            f"{n_duplicated} records repeat the key values of another record ({columns})"
        )
    return df


def add_key(fcd, df, keys):
    """Add the generated key column, returning (df, number of records dropped)"""
    hash_columns, allow_duplicates = keys.hash_columns, keys.allow_duplicates
    missing = [c for c in hash_columns if c not in df.columns]
    if missing:
        raise ValueError(f"hash_columns not present in data: {missing}")
    if keys.column == VALUE_KEY:
        return add_value_key(df, hash_columns, allow_duplicates), 0
    hash_geometry = GEOMETRY_COLUMN in hash_columns
    n_dropped = int(df.geometry.isna().sum()) if hash_geometry else 0
    # numeric columns are hashed as text copies (see _hash_text), so the compared
    # and written columns keep their types
    numeric = {
        c: f"_bcdata_hash_{c}"
        for c in hash_columns
        if c != GEOMETRY_COLUMN and pandas.api.types.is_numeric_dtype(df[c])
    }
    df = df.assign(**{copy: _hash_text(df[c]) for c, copy in numeric.items()})
    df = fcd.add_hash_key(
        df,
        HASH_KEY,
        [numeric.get(c, c) for c in hash_columns],
        # fcd can't hash a missing geometry: drop (and count) those records.
        # See bcgov/FIT_changedetector#141
        drop_null_geometry=True if hash_geometry else None,
        allow_duplicates=allow_duplicates,
    )
    return df.drop(columns=list(numeric.values())), n_dropped


def _key_list(values):
    """Sorted key values as Python values"""
    return [v.item() if hasattr(v, "item") else v for v in sorted(values)]


def tile_indexes(geometries):
    """The tiles (TILE_SIZE squares from TILE_ORIGIN) each geometry intersects: a set
    of (column, row) for each, empty for a missing or empty geometry. A geometry on a
    tile edge is in the tile above or to the right of it"""
    x0, y0 = TILE_ORIGIN
    result = []
    for geometry, (xmin, ymin, xmax, ymax) in zip(geometries, shapely.bounds(geometries)):
        if math.isnan(xmin):
            result.append(set())
            continue
        c0, r0 = math.floor((xmin - x0) / TILE_SIZE), math.floor((ymin - y0) / TILE_SIZE)
        c1 = max(c0, math.ceil((xmax - x0) / TILE_SIZE) - 1)
        r1 = max(r0, math.ceil((ymax - y0) / TILE_SIZE) - 1)
        tiles = [(c, r) for c in range(c0, c1 + 1) for r in range(r0, r1 + 1)]
        if len(tiles) > 1:
            # the tiles the geometry touches, not every tile its bounding box covers
            xs = numpy.array([x0 + c * TILE_SIZE for c, _ in tiles])
            ys = numpy.array([y0 + r * TILE_SIZE for _, r in tiles])
            boxes = shapely.box(xs, ys, xs + TILE_SIZE, ys + TILE_SIZE)
            tiles = [t for t, hit in zip(tiles, shapely.intersects(geometry, boxes)) if hit]
        result.append(set(tiles))
    return result


def _tiles_by_key(df, key, keys):
    """{key: set of tile indexes} of the records of df with the given keys. Each key
    must be on one record of df (callers pass the first record per key)"""
    rows = df[df[key].isin(keys)]
    geometry = rows.geometry
    if geometry.crs is not None and geometry.crs != TILE_CRS:
        geometry = geometry.to_crs(TILE_CRS)
    return dict(zip(rows[key], tile_indexes(geometry.to_numpy())))


def diff_files(path_a, path_b, keys):
    """Diff two mirror files, returning a summary dict: the change log's counts and
    keys columns, plus "tiles" (not a change log column): the number of changed records
    in each tile, {(column, row): Counter({change: count})}, or None for a table without
    geometry. log_change turns "tiles" into changed_tiles (see tile_column). keys is
    the table's KeyConfig.

    With allow_duplicates, records sharing a generated key with an earlier record in
    the same file can't be paired between files. As in fit_changedetector, the first
    record with each key is compared, and the others are counted and their keys
    listed (duplicate_keys_previous / duplicate_keys_current), not compared.
    """
    import fit_changedetector as fcd

    key, hash_columns = keys.column, keys.hash_columns

    df_a = read_snapshot(path_a)
    df_b = read_snapshot(path_b)
    incomparable = harmonize_types(df_a, df_b)
    if hash_columns:
        bad = sorted(set(incomparable) & set(hash_columns))
        if bad:
            raise ValueError(f"hash_columns changed type and can't be compared: {bad}")
    dropped = {"previous": 0, "current": 0}
    if hash_columns:
        df_a, dropped["previous"] = add_key(fcd, df_a, keys)
        df_b, dropped["current"] = add_key(fcd, df_b, keys)
    elif key in incomparable:
        raise ValueError(f"primary key {key} changed type and can't be compared")

    # columns whose type changed can't be compared
    ignored = [c for c in incomparable if c != key]
    diff = fcd.gdf_diff(
        df_a,
        df_b,
        key,
        ignore_fields=ignored or None,
        allow_duplicates=keys.allow_duplicates,
        # the mirror is a faithful copy: single to multipart is a change
        promote_multi=False,
    )
    new = set(diff["NEW"][key])
    deleted = set(diff["DELETED"][key])
    modified = set()
    for t in ("MODIFIED_ATTR", "MODIFIED_GEOM", "MODIFIED_BOTH"):
        modified |= set(diff[t][key])
    dup_a = df_a[key].duplicated(keep="first")
    dup_b = df_b[key].duplicated(keep="first")
    tiles = None
    if is_spatial(path_a) or is_spatial(path_b):
        # where inserted records are, where deleted records were, and both for updated
        # records (the first record with each key, as compared). A record is counted
        # once in each tile it touches
        first_a, first_b = df_a[~dup_a], df_b[~dup_b]
        previous = _tiles_by_key(first_a, key, modified)
        current = _tiles_by_key(first_b, key, modified)
        found = {
            "inserted": _tiles_by_key(first_b, key, new),
            "deleted": _tiles_by_key(first_a, key, deleted),
            "updated": {k: previous.get(k, set()) | current.get(k, set()) for k in modified},
        }
        tiles = collections.defaultdict(collections.Counter)
        for change, by_key in found.items():
            for record_tiles in by_key.values():
                for tile in record_tiles:
                    tiles[tile][change] += 1

    # records (not rows): an updated record is counted once. Generated keys are
    # fit_changedetector hashes of hash_columns
    summary = {
        "inserted": len(new),
        "deleted": len(deleted),
        "updated": len(modified),
        "unchanged": len(diff["UNCHANGED"]),
        "duplicates": int(dup_a.sum() + dup_b.sum()),
        "inserted_keys": _key_list(new),
        "deleted_keys": _key_list(deleted),
        "updated_keys": _key_list(modified),
        "data_changed": bool(new or deleted or modified),
        "ignored_columns": ignored,
        "dropped_null_geometry_previous": dropped["previous"],
        "dropped_null_geometry_current": dropped["current"],
        "fit_changedetector_version": fcd.__version__,
        "tiles": tiles,
    }
    if keys.allow_duplicates:
        # one key per record not compared (only the first record with a key is),
        # by file, so the two lists add up to duplicates
        summary["duplicate_keys_previous"] = _key_list(df_a.loc[dup_a, key])
        summary["duplicate_keys_current"] = _key_list(df_b.loc[dup_b, key])
    return summary


# ---------------------------------------------------------------------------
# replication
# ---------------------------------------------------------------------------


def list_of(arrow_type):
    """A list type, its items named as parquet writes them (element)"""
    return pyarrow.list_(pyarrow.field("element", arrow_type))


def _column(name, arrow_type, description, nullable=True):
    """A change log column, its description in the field's metadata"""
    return pyarrow.field(name, arrow_type, nullable, metadata={"description": description})


def change_log_schema(key_type):
    """Schema of a table's change log, given the arrow type of its key. The column
    descriptions are published in changes.schema.json (see changes_json_schema).
    After editing, regenerate it:

        uv run python -c 'import replicate; replicate.CHANGES_SCHEMA_PATH.write_text(replicate.changes_json_schema_text())'
    """
    string, count, flag = pyarrow.string(), pyarrow.int64(), pyarrow.bool_()
    keys, strings = list_of(key_type), list_of(string)
    c = _column
    return pyarrow.schema(
        [
            c(
                "checked",
                # whole seconds (see run), in ms: parquet has no seconds unit
                pyarrow.timestamp("ms", tz="UTC"),
                "When the change was found: the start of the run that checked the table. "
                "The change happened at the source between previous_downloaded and "
                "current_downloaded.",
                nullable=False,
            ),
            c(
                "previous_downloaded",
                string,
                "When the previous file was downloaded. Null for an initial load.",
            ),
            c("current_downloaded", string, "When the new file was downloaded."),
            c(
                "kind",
                string,
                "initial: the first load. changed: records or columns changed. "
                "metadata: only catalogue metadata changed.",
                nullable=False,
            ),
            c("data_changed", flag, "Records or columns changed.", nullable=False),
            c(
                "metadata_changed",
                strings,
                "Catalogue metadata fields of the file footer "
                f"({', '.join(METADATA_FIELDS)}) that differ from the previous file. "
                "Null for an initial load.",
            ),
            c("previous_content_hash", string, "content_hash of the previous file."),
            c("current_content_hash", string, "content_hash of the new file."),
            c("previous_schema_hash", string, "schema_hash of the previous file."),
            c("current_schema_hash", string, "schema_hash of the new file."),
            c("previous_feature_count", count, "Records in the previous file."),
            c("current_feature_count", count, "Records in the new file."),
            c("inserted", count, "Records inserted. Null unless kind is changed."),
            c("deleted", count, "Records deleted. Null unless kind is changed."),
            c("updated", count, "Records updated. Null unless kind is changed."),
            c("unchanged", count, "Records unchanged. Null unless kind is changed."),
            c(
                "duplicates",
                count,
                "Records not compared because their generated key repeats another's "
                "(allow_duplicates only).",
            ),
            c("inserted_keys", keys, "Keys of the inserted records."),
            c("deleted_keys", keys, "Keys of the deleted records."),
            c("updated_keys", keys, "Keys of the updated records."),
            c(
                "changed_tiles",
                list_of(TILE_TYPE),
                f"Where the changed records are: for each {TILE_SIZE // 1000} km tile with "
                f"changes, its bounds ({TILE_CRS}) and the number of records inserted, "
                "deleted and updated in it. A record is counted in every tile it touches: "
                "inserted records where they are, deleted records where they were, updated "
                "records in both. Tiles are aligned to the Hectares BC 100 m grid. Null "
                "when no changed record has a geometry.",
            ),
            c(
                "duplicate_keys_previous",
                keys,
                "Keys repeated in the previous file (allow_duplicates only).",
            ),
            c(
                "duplicate_keys_current",
                keys,
                "Keys repeated in the new file (allow_duplicates only).",
            ),
            c("columns_added", strings, "Columns added."),
            c("columns_removed", strings, "Columns removed."),
            c(
                "columns_retyped",
                string,
                "Columns whose type changed, as JSON: {column: [previous type, new type]}.",
            ),
            c(
                "key_column",
                string,
                "The column records were matched on: the primary key, or the generated key.",
            ),
            c(
                "key_generated",
                flag,
                "The key was generated from hash_columns.",
                nullable=False,
            ),
            c("hash_columns", strings, "Columns the generated key is made from."),
            c(
                "allow_duplicates",
                flag,
                "Records with a repeated generated key are allowed: the first is compared "
                "and the rest counted in duplicates.",
                nullable=False,
            ),
            c(
                "rekeyed",
                flag,
                "The key (key_column or hash_columns) changed since the previous row, "
                "accepted with rekey: keys before and after don't refer to the same "
                "records.",
                nullable=False,
            ),
            c(
                "ignored_columns",
                strings,
                "Columns left out of the comparison because their type changed.",
            ),
            c(
                "dropped_null_geometry_previous",
                count,
                "Records of the previous file without geometry, left out of a "
                "geometry-hashed comparison.",
            ),
            c(
                "dropped_null_geometry_current",
                count,
                "Records of the new file without geometry, left out of a geometry-hashed "
                "comparison.",
            ),
            c(
                "partitions_added",
                strings,
                "Partitions added. Null for a table that isn't partitioned.",
            ),
            c(
                "partitions_removed",
                strings,
                "Partitions removed. Null for a table that isn't partitioned.",
            ),
            c(
                "partitions_changed",
                strings,
                "Partitions with records inserted, deleted or updated. Null for a table "
                "that isn't partitioned.",
            ),
            c("bcdata_version", string, "The bcdata version the run used."),
            c(
                "fit_changedetector_version",
                string,
                "The fit_changedetector version the run used.",
            ),
            c("bc2parquet_commit", string, "The bc2parquet git commit the run used."),
        ]
    )


# bcdata footer fields describing the table, from the BC Data Catalogue. They
# aren't part of content_hash, so an edit to the catalogue record alone is found
# by comparing them
METADATA_FIELDS = ("description", "comments", "columns", "catalogue")


def metadata_changes(previous_meta, new_meta):
    """Names of the METADATA_FIELDS that differ between two files' footers"""
    return [f for f in METADATA_FIELDS if previous_meta.get(f) != new_meta.get(f)]


def key_type(path, keys):
    """Arrow type of a table's key, in the change log"""
    if keys.hash_columns:
        return pyarrow.string()
    return pq.read_schema(path).field(keys.column).type


# change log columns holding key values
KEY_LIST_COLUMNS = (
    "inserted_keys",
    "deleted_keys",
    "updated_keys",
    "duplicate_keys_previous",
    "duplicate_keys_current",
)


# Change logs count changed records in tiles: TILE_SIZE squares in TILE_CRS, aligned
# to the Hectares BC 100 m grid (cell edges at ...87.5 m; TILE_ORIGIN is the lower-left
# corner of its extent), so they line up with the provincial hectare rasters (eg
# castor, FAIB). Each tile is recorded by its bounds, so readers needn't know these
TILE_SIZE = 10_000
TILE_ORIGIN = (159587.5, 173787.5)
TILE_CRS = "EPSG:3005"
CHANGE_KINDS = ("inserted", "deleted", "updated")
TILE_TYPE = pyarrow.struct(
    [(n, pyarrow.float64()) for n in ("xmin", "ymin", "xmax", "ymax")]
    + [(c, pyarrow.int64()) for c in CHANGE_KINDS]
)


def tile_column(tiles):
    """changed_tiles of a change log row, from the "tiles" a diff returned
    ({(column, row): {change: count}}, or None for a table without geometry): a tile's
    bounds and counts, in column then row order. None when no tile has changes"""
    if not tiles:
        return None
    x0, y0 = TILE_ORIGIN
    return [
        {
            "xmin": x0 + c * TILE_SIZE,
            "ymin": y0 + r * TILE_SIZE,
            "xmax": x0 + (c + 1) * TILE_SIZE,
            "ymax": y0 + (r + 1) * TILE_SIZE,
            **{k: counts.get(k, 0) for k in CHANGE_KINDS},
        }
        for (c, r), counts in sorted(tiles.items())
    ]


def _keys_as_strings(log_table):
    string_keys = list_of(pyarrow.string())
    for name in KEY_LIST_COLUMNS:
        i = log_table.schema.get_field_index(name)
        if i >= 0:
            # the field, not its name, keeps its description
            field = log_table.schema.field(i).with_type(string_keys)
            log_table = log_table.set_column(i, field, log_table[name].cast(string_keys))
    return log_table


def read_change_log(dest, table, local_path):
    """The table's change log, or None if it has none"""
    try:
        dest.download(local_path, *change_log_parts(table))
    except FileNotFoundError:
        return None
    return pq.read_table(local_path)


def _keys_logged(change_log):
    """Whether any change log row lists keys"""
    for name in KEY_LIST_COLUMNS:
        if name in change_log.column_names and any(change_log[name].to_pylist()):
            return True
    return False


def check_key(table, keys, change_log, rekey):
    """Compare the table's key with the last change log row's.

    Returns True if the key changed (and rekey allows it). Raises RekeyError if it
    changed and rekey is not set: keys before and after the change would not refer
    to the same records, eg after hash_columns is edited every record is reported
    as deleted and inserted.
    """
    if change_log is None or change_log.num_rows == 0:
        return False
    last = change_log.slice(change_log.num_rows - 1).to_pylist()[0]
    previous = (last["key_column"], last["hash_columns"])
    current = (keys.column, keys.hash_columns)
    if previous == current:
        if rekey:
            log.warning(f"{table}: rekey is set but the key is unchanged, remove it")
        return False

    def describe(column, hash_columns):
        if not hash_columns:
            return f"primary key {column}"
        return f"{'hash' if column == HASH_KEY else 'values'} of {hash_columns}"

    if not _keys_logged(change_log):
        # only rows without keys (eg the initial load): nothing logged refers to records
        # by the old key, so the new key needs no rekey
        log.info(f"{table}: key changed from {describe(*previous)} to {describe(*current)}")
        return False
    if not rekey:
        raise RekeyError(
            f"{table}: key changed from {describe(*previous)} to {describe(*current)} "
            "since the last change. Keys logged before and after won't refer to the "
            "same records. Set rekey = true for this table to accept it (and remove it "
            "once the change is logged)"
        )
    log.warning(f"{table}: rekeyed from {describe(*previous)} to {describe(*current)}")
    return True


# change log footer key: the mirror file its last row describes (content_hash and
# downloaded of the file uploaded after the log). A run that logs a change but fails
# to upload the mirror file leaves a log whose last row the mirror doesn't match
LAST_CHANGE_KEY = b"last_change"


def write_change_log(log_table, local_path, partitions=None):
    """Write a change log, recording its last row's mirror file in the footer (for a
    partitioned table: partitions, {partition: content_hash, or None if removed} of
    the partitions the row changed)"""
    last = log_table.slice(log_table.num_rows - 1).to_pylist()[0] if log_table.num_rows else {}
    last_change = {
        "content_hash": last.get("current_content_hash"),
        "downloaded": last.get("current_downloaded"),
    }
    if partitions is not None:
        last_change["partitions"] = partitions
    pq.write_table(
        log_table.replace_schema_metadata({LAST_CHANGE_KEY: json.dumps(last_change)}),
        local_path,
        **PARQUET_COMPRESSION,
    )


def last_change(log_footer):
    """The last_change footer entry of a change log (FileMetaData), or None for a log
    written without one"""
    raw = (log_footer.metadata or {}).get(LAST_CHANGE_KEY)
    return json.loads(raw) if raw else None


def is_published(change, mirror_meta):
    """Whether the mirror file is the one a change log's last row describes"""
    if change is None or change.get("content_hash") is None:
        # no record of it (or an empty log): assume so
        return True
    return bool(mirror_meta) and (
        (mirror_meta["content_hash"], mirror_meta.get("downloaded"))
        == (change["content_hash"], change["downloaded"])
    )


def append_change_log(change_log, row, schema, local_path, partitions=None):
    """Write the change log (or None) with a row added, to local_path.

    The log is uploaded by the caller (S3 has no append, so each change rewrites
    the whole file). Key columns of a different type in earlier rows are widened
    where possible (eg int32 to int64). Where they can't be (a rekey from an
    integer primary key to a generated string key, or back), the key columns of
    every row are converted to strings, so the history stays in one file. Each
    row's key_column says what its keys are.
    """
    log_table = pyarrow.Table.from_pylist([row], schema=schema)
    if change_log is not None:
        try:
            log_table = pyarrow.concat_tables([change_log, log_table], promote_options="permissive")
        except (pyarrow.ArrowTypeError, pyarrow.ArrowInvalid):
            log.warning("key type changed, change log keys converted to strings")
            log_table = pyarrow.concat_tables(
                [_keys_as_strings(change_log), _keys_as_strings(log_table)],
                promote_options="permissive",
            )
    write_change_log(log_table, local_path, partitions)
    return log_table


def _json_value(value):
    if isinstance(value, datetime):
        return value.isoformat()
    return value


# change log columns left out of changes.json
PER_RECORD_COLUMNS = (*KEY_LIST_COLUMNS, "changed_tiles")


def change_summary(table, log_table):
    """The change log without its key lists and changed_tiles, as a JSON-serializable
    dict"""
    columns = [c for c in log_table.column_names if c not in PER_RECORD_COLUMNS]
    changes = []
    for row in log_table.select(columns).to_pylist():
        row = {k: _json_value(v) for k, v in row.items()}
        if row.get("columns_retyped"):
            row["columns_retyped"] = json.loads(row["columns_retyped"])
        changes.append(row)
    return {"table": table, "changes": changes}


# changes.schema.json is generated from change_log_schema by changes_json_schema.
# KEY_PLACEHOLDER stands in for the key's type, which differs between tables
KEY_PLACEHOLDER = pyarrow.null()
# JSON Schema of columns whose JSON values say more than their arrow type
CHANGES_JSON_COLUMNS = {
    "previous_downloaded": {"format": "date-time"},
    "current_downloaded": {"format": "date-time"},
    "kind": {"enum": ["initial", "changed", "metadata"]},
    # a JSON string in changes.parquet, an object in changes.json
    "columns_retyped": {
        "type": ["object", "null"],
        "additionalProperties": {
            "type": "array",
            "items": {"type": "string"},
            "minItems": 2,
            "maxItems": 2,
        },
    },
}


def _arrow_type_name(arrow_type):
    if arrow_type == list_of(KEY_PLACEHOLDER):
        return "list<element: key>"
    return str(arrow_type)


def _json_type(arrow_type):
    """JSON Schema of a change log value of an arrow type"""
    if arrow_type == KEY_PLACEHOLDER:
        return {"$ref": "#/$defs/key"}
    if pyarrow.types.is_timestamp(arrow_type):
        return {"type": "string", "format": "date-time"}
    if pyarrow.types.is_string(arrow_type):
        return {"type": "string"}
    if pyarrow.types.is_integer(arrow_type):
        return {"type": "integer"}
    if pyarrow.types.is_floating(arrow_type):
        return {"type": "number"}
    if pyarrow.types.is_boolean(arrow_type):
        return {"type": "boolean"}
    if pyarrow.types.is_list(arrow_type):
        return {"type": "array", "items": _json_type(arrow_type.value_type)}
    if pyarrow.types.is_struct(arrow_type):
        names = [f.name for f in arrow_type]
        return {
            "type": "object",
            "required": names,
            "additionalProperties": False,
            "properties": {f.name: _json_type(f.type) for f in arrow_type},
        }
    raise TypeError(f"no JSON Schema for {arrow_type}")


def changes_json_schema():
    """JSON Schema of the change log (changes.parquet and changes.json), from
    change_log_schema"""
    properties = {}
    for field in change_log_schema(KEY_PLACEHOLDER):
        description = field.metadata[b"description"].decode()
        if field.name in PER_RECORD_COLUMNS:
            description += " Only in changes.parquet."
        prop = {"description": description, **_json_type(field.type)}
        prop.update(CHANGES_JSON_COLUMNS.get(field.name, {}))
        if field.nullable and isinstance(prop.get("type"), str):
            prop["type"] = [prop["type"], "null"]
        if field.nullable and "enum" in prop:
            prop["enum"] = [*prop["enum"], None]
        prop["x-arrow-type"] = _arrow_type_name(field.type)
        properties[field.name] = prop
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": CHANGES_SCHEMA,
        "title": "bc2parquet change log",
        "description": (
            "A table's change log, one row per initial load, change or metadata change, "
            "oldest first: changes.parquet, and changes.json (the same rows without the "
            "columns only in changes.parquet). x-arrow-type is a column's type in "
            "changes.parquet. Times are UTC. Counts are of records, not rows. Generated "
            "from replicate.py (changes_json_schema): don't edit."
        ),
        "type": "object",
        "required": ["table", "changes"],
        "additionalProperties": False,
        "properties": {
            "table": {
                "description": "The table's name (lowercase, eg whse_fish.pscis_assessment_svw).",
                "type": "string",
                "pattern": "^[a-z0-9_.]+$",
            },
            "changes": {
                "description": "The change log's rows.",
                "type": "array",
                "items": {
                    "$ref": "#/$defs/change",
                    "properties": {name: False for name in PER_RECORD_COLUMNS},
                },
            },
        },
        "$defs": {
            "key": {
                "description": (
                    "A record's key: its value of key_column. Of the type of the table's "
                    "current key: the primary key's type (eg int64), or string for a "
                    "generated key. After a rekey between the two, every row's keys "
                    "are strings."
                ),
                "type": ["integer", "string"],
                "x-arrow-type": "the primary key's type, or string",
            },
            "change": {
                "description": "A row of the change log.",
                "type": "object",
                "required": [n for n in properties if n not in PER_RECORD_COLUMNS],
                "additionalProperties": False,
                "properties": properties,
            },
        },
    }


def changes_json_schema_text():
    """changes.schema.json's contents"""
    return json.dumps(changes_json_schema(), indent=2) + "\n"


class Download:
    """Downloads the configured tables: WFS tables with bcdata.to_parquet, file
    sources with filesource.to_parquet (each source downloaded once while its tables
    are checked, to workdir)"""

    def __init__(self, config, workdir):
        self.config = config
        self.sources = filesource.Sources(workdir)
        self.source_info = {}  # {source: source_info}, from one request per run
        self.definitions = {}  # {catalogue: table definition}, one lookup per run

    def __call__(self, table, out_path, partition=None):
        """Write the table (or one partition of a partitioned table: its source
        table's name) to out_path"""
        fields = self.config[table]
        if "source" not in fields:
            return bcdata.to_parquet(
                table,
                out_path=out_path,
                columns=self.wfs_columns(table, fields),
                sortby=self.wfs_sortby(table, fields),
            )
        path, info = self.sources.open(fields["source"], fields.get("source_password"))
        provenance = self._provenance(fields, info)
        if partition is not None:
            provenance["partition"] = partition
        return filesource.to_parquet(
            path,
            partition or source_table(table, fields),
            out_path,
            name=table,
            provenance=provenance,
            primary_key=fields.get("primary_key"),
            hash_columns=fields.get("hash_columns"),
            allow_duplicates=fields.get("allow_duplicates", False),
            columns=fields.get("columns"),
            exclude_columns=fields.get("exclude_columns"),
            column_types=fields.get("column_types"),
            # a partitioned table's record is in the manifest only
            table_definition=None if partition else self.table_definition(table),
        )

    @staticmethod
    def wfs_columns(table, fields):
        """The columns to download from the WFS: every column in its current schema but
        exclude_columns (so a column the source adds is still mirrored), or None for
        all"""
        exclude = fields.get("exclude_columns")
        if not exclude:
            return None
        schema = bcdata.wfs.BCWFS().get_schema(table.upper())
        return [c.lower() for c in schema["properties"] if c.lower() not in exclude]

    @staticmethod
    def wfs_sortby(table, fields):
        """For a table keyed on hash_columns, the sort for its download: the hash
        columns (not the geometry), then the table's request sort key. Records at the same place
        are written in the order they're downloaded, so this keeps their order (and the
        content hash) the same when the sort key is a regenerated id. None: bcdata's
        sort (the sort key)"""
        columns = [c.upper() for c in fields.get("hash_columns", []) if c != GEOMETRY_COLUMN]
        if not columns:
            return None
        # last, so the order is the same on every page (records may repeat the hash
        # columns' values, with allow_duplicates)
        sort_key = bcdata.wfs.BCWFS().get_sortkey(table.upper()).upper()
        return ",".join(columns + ([sort_key] if sort_key not in columns else []))

    @staticmethod
    def _provenance(fields, info):
        return {
            "source_url": fields["source"],
            "source_etag": info.get("etag"),
            "source_last_modified": info.get("last_modified"),
        }

    def table_definition(self, table):
        """The BC Data Catalogue record (bcdata's table definition) of the table's
        catalogue option, or None (no option, or the lookup failed)"""
        name = self.config[table].get("catalogue")
        if name is None:
            return None
        if name not in self.definitions:
            try:
                self.definitions[name] = bcdata.bcdc.get_table_definition(name.upper())
            except Exception as e:  # noqa: BLE001 - nice to have, as in bcdata
                log.warning(f"{table}: no BC Data Catalogue record for {name}: {e}")
                self.definitions[name] = None
        return self.definitions[name]

    def partitions(self, table):
        """Names of a partitioned table's partitions in its source (downloaded)"""
        fields = self.config[table]
        path, _ = self.sources.open(fields["source"], fields.get("source_password"))
        return partition_names(fields, filesource.list_tables(path))

    def source_state(self, table):
        """A file source's ETag and the table's options, as its manifest entry's
        source_checked records them (None for a WFS table). The downloaded source's
        ETag, or else one from a request for its first byte"""
        fields = self.config[table]
        source = fields.get("source")
        if source is None:
            return None
        current = self.sources.current
        if current and current[0] == source:
            info = current[3]
        else:
            if source not in self.source_info:
                self.source_info[source] = filesource.source_info(source)
            info = self.source_info[source]
        return source_state(fields, info)

    def close(self):
        self.sources.close()


# the options a file source's files are written with: a change to one rewrites them
SOURCE_OPTIONS = (
    "source_table",
    "partition_tables",
    "primary_key",
    "columns",
    "exclude_columns",
    "column_types",
    "catalogue",
)


def source_state(fields, info):
    """A file source table's state, as its manifest entry's source_checked records
    it: the source's ETag (from filesource.source_info) and the table's options"""
    return {
        "source_etag": info.get("etag"),
        "options": {k: fields.get(k) for k in SOURCE_OPTIONS},
    }


def _checked(fields, entry, info):
    """Whether replication last read the table from this version of its source, with
    these options (source_checked), so validation needn't read it. Not for a table
    with hash_columns, which source_checked doesn't record"""
    if "hash_columns" in fields or not info.get("etag"):
        return False
    return (entry or {}).get("source_checked") == source_state(fields, info)


def source_unchanged(dest, table, download):
    """Whether a file source's ETag and the table's options are those its last check
    recorded (the manifest's source_checked), so it needn't be downloaded"""
    source_state = getattr(download, "source_state", None)
    state = source_state(table) if source_state else None
    if not state or not state["source_etag"]:
        return False
    return read_manifest(dest)["tables"].get(table, {}).get("source_checked") == state


def run_order(config, tables):
    """Tables in the order to check them: grouped by file source (so each source is
    downloaded once), WFS tables first, then by name"""
    return sorted(tables, key=lambda t: (config[t].get("source", ""), t))


def replicate_table(dest, table, fields, now, download=None, table_metadata=None):
    """Check one table and update the mirror, returning its new manifest fields"""
    download = download or bcdata.to_parquet
    keys = key_config(table, fields, table_metadata)
    if "partition_tables" in fields:
        return replicate_partitioned(dest, table, fields, now, download, keys)
    with tempfile.TemporaryDirectory(prefix="bcdata_replicate_") as tmpdir:
        mirror = dest.read_footer(*mirror_parts(table))
        previous_meta = read_bcdata_metadata(mirror[0]) if mirror else None
        entry = {"checked": now.isoformat(timespec="seconds")}
        if mirror:
            # refreshed on every check, so the manifest catches up with a mirror file
            # whose upload a failed run didn't record
            entry.update(describe_mirror_file(table, *mirror))

        # a change logged by a run that failed before uploading its mirror file:
        # drop it, it's compared again below
        change_log = None
        log_footer = dest.read_footer(*change_log_parts(table))
        trimmed = bool(log_footer) and not is_published(last_change(log_footer[0]), previous_meta)
        if trimmed:
            change_log = drop_last_change(dest, table, tmpdir)

        def save_trimmed_log():
            # the log without the dropped row, when no row is added to it
            if trimmed:
                upload_change_log(dest, table, change_log, tmpdir)

        if previous_meta and not trimmed and source_unchanged(dest, table, download):
            log.info(f"{table}: source unchanged ({previous_meta['feature_count']} features)")
            entry["status"] = "unchanged"
            return entry

        new_path = os.path.join(tmpdir, "current.parquet")
        download(table, out_path=new_path)
        new_meta = read_bcdata_metadata(new_path)
        # a configured catalogue whose lookup failed isn't recorded as checked, so
        # the next run downloads again and retries it
        if "source" in fields and not (
            "catalogue" in fields and download.table_definition(table) is None
        ):
            entry["source_checked"] = download.source_state(table)
        # check every download, not only changed ones, so a key that stops being
        # unique is reported the first time it happens
        if keys.hash_columns and not keys.allow_duplicates:
            n_duplicates = count_duplicates(new_path, keys.hash_columns)
            if n_duplicates:
                raise DuplicateKeyError(
                    f"{table}: {n_duplicates} records repeat the hash_columns values of "
                    "another record. Add columns to hash_columns, or set "
                    "allow_duplicates = true"
                )

        same_content = bool(previous_meta) and (
            previous_meta["content_hash"] == new_meta["content_hash"]
        )
        # bcdata.to_parquet still writes the file if the BC Data Catalogue lookup
        # fails, without the catalogue metadata. Don't replace a mirror file that has
        # it with one that doesn't, or log the gap as a metadata change
        if previous_meta and previous_meta.get("catalogue") and not new_meta.get("catalogue"):
            if same_content:
                log.warning(
                    f"{table}: unchanged, but no catalogue record in the download "
                    "(catalogue unavailable?), mirror metadata not compared"
                )
                save_trimmed_log()
                entry["status"] = "unchanged"
                return entry
            raise CatalogueMissingError(
                f"{table}: changed, but the download has no catalogue record (catalogue "
                "unavailable, or the record removed), mirror not replaced"
            )
        changed_metadata = metadata_changes(previous_meta, new_meta) if previous_meta else None
        if same_content and not changed_metadata:
            log.info(f"{table}: unchanged ({new_meta['feature_count']} features)")
            save_trimmed_log()
            entry["status"] = "unchanged"
            return entry

        # before diffing: a changed key needs rekey
        if log_footer and not trimmed:
            change_log = read_change_log(
                dest, table, os.path.join(tmpdir, "change_log_previous.parquet")
            )
        rekeyed = check_key(table, keys, change_log, fields.get("rekey", False))

        row = change_row(now, keys, rekeyed, previous_meta, new_meta, changed_metadata)
        if previous_meta is None:
            log.info(f"{table}: initial load ({new_meta['feature_count']} features)")
            row["kind"] = "initial"
            row["data_changed"] = True
        elif same_content:
            # same records, new description: replace the file so its footer is
            # current. Nothing to diff
            log.info(f"{table}: metadata changed {changed_metadata}")
            row["kind"] = "metadata"
            row["data_changed"] = False
        else:
            previous_path = os.path.join(tmpdir, "previous.parquet")
            dest.download(previous_path, *mirror_parts(table))
            row["kind"] = "changed"
            columns = schema_changes(previous_path, new_path)
            summary = diff_files(previous_path, new_path, keys)
            row.update(summary)
            row["columns_added"] = columns["added"]
            row["columns_removed"] = columns["removed"]
            row["columns_retyped"] = json.dumps(columns["retyped"]) if columns["retyped"] else None
            if columns["added"] or columns["removed"]:
                row["data_changed"] = True
            counts = {k: summary[k] for k in ("inserted", "deleted", "updated", "duplicates")}
            log.info(f"{table}: changed {counts}")

        log_change(dest, table, tmpdir, change_log, row, key_type(new_path, keys))
        # the mirror file last, so every uploaded mirror file has a change log row
        uploaded = dest.upload(new_path, *mirror_parts(table))
        entry.update(describe_file(table, pq.read_metadata(new_path)))
        # the object's size and ETag (as a HEAD request returns it), so readers can
        # tell whether a copy is current without reading the file
        entry["size"] = os.path.getsize(new_path)
        entry["etag"] = uploaded.get("e_tag")
        entry["status"] = row["kind"]
        entry["changed"] = now.isoformat(timespec="seconds")
        return entry


@cache
def bc2parquet_commit():
    """The commit of this repository the script runs from (None if it isn't a git
    checkout), recorded in the change log: this code decides the files written and
    the changes found"""
    try:
        result = subprocess.run(
            ["git", "-C", os.path.dirname(os.path.abspath(__file__)), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return result.stdout.strip()


def change_row(now, keys, rekeyed, previous_meta, new_meta, metadata_changed):
    """A change log row's fields describing the check, its key and the two versions"""
    row = {
        "checked": now,
        "rekeyed": rekeyed,
        "key_column": keys.column,
        "key_generated": bool(keys.hash_columns),
        "hash_columns": keys.hash_columns,
        "allow_duplicates": keys.allow_duplicates,
        "metadata_changed": metadata_changed,
        "bcdata_version": bcdata.__version__,
        "bc2parquet_commit": bc2parquet_commit(),
    }
    for prefix, meta in (("previous", previous_meta), ("current", new_meta)):
        for k in ("content_hash", "schema_hash", "feature_count", "downloaded"):
            row[f"{prefix}_{k}"] = (meta or {}).get(k)
    return row


def log_change(dest, table, tmpdir, change_log, row, key_type, partitions=None):
    """Add row to the change log (None: a new log) and upload it and changes.json.
    Callers upload the mirror file(s) after this. partitions: see write_change_log.
    """
    log_local = os.path.join(tmpdir, "change_log.parquet")
    row = dict(row)  # the diff's "tiles" becomes changed_tiles
    row["changed_tiles"] = tile_column(row.pop("tiles", None))
    schema = change_log_schema(key_type)
    log_table = append_change_log(change_log, row, schema, log_local, partitions)
    dest.upload(log_local, *change_log_parts(table))
    dest.write_json(change_summary(table, log_table), *change_summary_parts(table), sort_keys=False)


def upload_change_log(dest, table, log_table, tmpdir):
    """Write and upload a change log as it is (no row added), and its changes.json"""
    log_local = os.path.join(tmpdir, "change_log.parquet")
    write_change_log(log_table, log_local)
    dest.upload(log_local, *change_log_parts(table))
    dest.write_json(change_summary(table, log_table), *change_summary_parts(table), sort_keys=False)


def drop_last_change(dest, table, tmpdir):
    """The table's change log without its last row, which describes a mirror file
    that was never uploaded"""
    change_log = read_change_log(dest, table, os.path.join(tmpdir, "change_log_previous.parquet"))
    last = change_log.slice(change_log.num_rows - 1).to_pylist()[0]
    log.warning(
        f"{table}: dropping the change logged at {last['checked'].isoformat()}, "
        "its mirror file was never uploaded"
    )
    return change_log.slice(0, change_log.num_rows - 1)


def describe_mirror_file(table, footer, head):
    """Manifest fields of a table's mirror file in the destination, from its footer
    (FileMetaData) and head (obstore head result)"""
    return {
        **describe_file(table, footer),
        "size": head["size"],
        "etag": head.get("e_tag"),
    }


def describe_file(table, footer):
    """Manifest fields describing a table's mirror file, from its footer (FileMetaData)"""
    meta = read_bcdata_metadata(footer)
    fields = {
        "path": "/".join(mirror_parts(table)),
        "changes": "/".join(change_summary_parts(table)),
        "feature_count": meta["feature_count"],
        "primary_key": meta.get("primary_key"),
        "schema_hash": meta.get("schema_hash"),
        "content_hash": meta["content_hash"],
        "downloaded": meta.get("downloaded"),
    }
    fields.update(catalogue_fields(meta.get("catalogue")))
    # the WFS, or the file source
    fields["source_url"] = meta.get("source_url")
    geo = json.loads((footer.metadata or {}).get(b"geo", b"null"))
    if geo:
        column = geo["columns"][geo["primary_column"]]
        fields["geometry_types"] = column.get("geometry_types")
        fields["bbox"] = column.get("bbox")  # absent when there are no geometries
    return fields


# ---------------------------------------------------------------------------
# partitioned tables
# ---------------------------------------------------------------------------


def partition_parts(table, partition=None):
    """Path of a partitioned table's folder of partitions, or of one partition"""
    if partition is None:
        return (table, table)
    return (table, table, f"{partition}.parquet")


def _geo_column(footer):
    geo = json.loads((footer.metadata or {}).get(b"geo", b"null"))
    return geo["columns"][geo["primary_column"]] if geo else None


def describe_partition(table, partition, footer, size, etag):
    """Manifest fields of one partition, from its footer (FileMetaData)"""
    meta = read_bcdata_metadata(footer)
    fields = {
        "path": "/".join(partition_parts(table, partition)),
        "size": size,
        "etag": etag,
        "feature_count": meta["feature_count"],
        "schema_hash": meta.get("schema_hash"),
        "content_hash": meta["content_hash"],
        "downloaded": meta.get("downloaded"),
    }
    column = _geo_column(footer)
    if column:
        fields["geometry_types"] = column.get("geometry_types")
        fields["bbox"] = column.get("bbox")
    return fields


def mirror_partitions(dest, table):
    """{partition: manifest fields} of a partitioned table's files in the
    destination, from their footers"""
    found = {}
    prefix = dest.key(*partition_parts(table)) + "/"
    for meta in dest.list(*partition_parts(table)):
        name = meta["path"].removeprefix(prefix)
        if "/" in name or not name.endswith(".parquet"):
            continue
        partition = name.removesuffix(".parquet")
        footer, head = dest.read_footer(*partition_parts(table, partition))
        found[partition] = describe_partition(
            table, partition, footer, head["size"], head.get("e_tag")
        )
    return dict(sorted(found.items()))


def partitioned_content_hash(partitions):
    """A partitioned table's content_hash: the hash of its partitions' names and
    content_hashes"""
    hashes = sorted((name, p["content_hash"]) for name, p in partitions.items())
    return "sha256:" + hashlib.sha256(json.dumps(hashes).encode()).hexdigest()


def partitioned_state(partitions):
    """The footer fields (content_hash, schema_hash, feature_count, downloaded) of a
    partitioned table as a whole, or None if it has no partitions"""
    if not partitions:
        return None
    schema_hashes = {p.get("schema_hash") for p in partitions.values()}
    return {
        "content_hash": partitioned_content_hash(partitions),
        # null if the partitions differ (a run that failed part way through)
        "schema_hash": schema_hashes.pop() if len(schema_hashes) == 1 else None,
        "feature_count": sum(p["feature_count"] for p in partitions.values()),
        "downloaded": max(p.get("downloaded") or "" for p in partitions.values()) or None,
    }


def describe_partitioned(table, partitions, primary_key):
    """Manifest fields of a partitioned table, from its partitions' fields. As for a
    mirror file, geometry_types and bbox are absent for a table without a geometry,
    and bbox when it has no geometries"""
    state = partitioned_state(partitions)
    fields = {
        "path": "/".join(partition_parts(table)) + "/",
        "size": sum(p["size"] for p in partitions.values()),
        "changes": "/".join(change_summary_parts(table)),
        "feature_count": state["feature_count"],
        "primary_key": primary_key,
        "schema_hash": state["schema_hash"],
        "content_hash": state["content_hash"],
        "downloaded": state["downloaded"],
        "partitions": partitions,
    }
    spatial = [p for p in partitions.values() if "geometry_types" in p]
    if spatial:
        fields["geometry_types"] = sorted({t for p in spatial for t in p["geometry_types"]})
        boxes = [p["bbox"] for p in spatial if p.get("bbox")]
        if boxes:
            fields["bbox"] = [
                min(b[0] for b in boxes),
                min(b[1] for b in boxes),
                max(b[2] for b in boxes),
                max(b[3] for b in boxes),
            ]
    return fields


def unpublished_partitions(change, mirror):
    """The partitions of a change log's last row that the mirror doesn't have:
    {partition: content_hash (None: removed)}. Empty if they're all published, or
    there is no record of them"""
    logged = (change or {}).get("partitions") or {}
    return {
        name: content_hash
        for name, content_hash in logged.items()
        if (mirror.get(name) or {}).get("content_hash") != content_hash
    }


def _empty_like(path, out_path):
    """An empty parquet file with the schema of another, to diff a partition added
    or removed against"""
    pq.write_table(pq.read_schema(path).empty_table(), out_path)
    return out_path


def _add_summaries(total, summary):
    """Add one partition's diff_files summary to the total of a partitioned table's
    summaries, returning the total. Values are combined by type: booleans are OR'd
    (checked before integers, as bool is a subclass of int), integers summed, lists
    joined without duplicates (the caller sorts the key lists), and "tiles" counts
    summed; other values keep the last partition's value"""
    for name, value in summary.items():
        if isinstance(value, bool):
            total[name] = total.get(name, False) or value
        elif isinstance(value, int):
            total[name] = total.get(name, 0) + value
        elif isinstance(value, list):
            total[name] = list(dict.fromkeys([*total.get(name, []), *value]))
        elif name == "tiles":
            if value is not None:
                merged = total.get(name) or collections.defaultdict(collections.Counter)
                for tile, counts in value.items():
                    merged[tile].update(counts)
                total[name] = merged
            else:
                total.setdefault(name, None)
        else:
            total[name] = value
    return total


def diff_partitions(table, dest, mirror, new, keys, tmpdir):
    """Diff the partitions that differ between the mirror ({partition: manifest
    fields}) and the download ({partition: local path}), returning (summary,
    {partition: content_hash or None} of the partitions changed, column changes)"""
    total, changed = {}, {}
    columns = None
    unchanged = 0  # records of the partitions not diffed (unchanged)
    for name in sorted(set(mirror) | set(new)):
        new_path = new.get(name)
        new_hash = read_bcdata_metadata(new_path)["content_hash"] if new_path else None
        if name in mirror and mirror[name]["content_hash"] == new_hash:
            unchanged += mirror[name]["feature_count"]
            continue
        changed[name] = new_hash
        previous_path = os.path.join(tmpdir, f"previous_{name}.parquet")
        if name in mirror:
            dest.download(previous_path, *partition_parts(table, name))
        if new_path is None:
            new_path = _empty_like(previous_path, os.path.join(tmpdir, f"empty_{name}.parquet"))
        elif name not in mirror:
            _empty_like(new_path, previous_path)
        elif columns is None:
            columns = schema_changes(previous_path, new_path)
        summary = diff_files(previous_path, new_path, keys)
        log.info(
            f"{table} {name}: "
            + str({k: summary[k] for k in ("inserted", "deleted", "updated", "duplicates")})
        )
        _add_summaries(total, summary)
        os.remove(previous_path)
    total["unchanged"] += unchanged
    for name in ("inserted_keys", "deleted_keys", "updated_keys"):
        total[name] = sorted(total[name])
    total["data_changed"] = bool(total["inserted"] or total["deleted"] or total["updated"])
    columns = columns or {"added": [], "removed": [], "retyped": {}}
    return total, changed, columns


def check_partition_schemas(table, paths):
    """Fail if the partitions ({partition: local path}) differ in columns or types,
    naming the differences from the most common schema"""
    schemas = {name: pq.read_schema(path) for name, path in paths.items()}
    columns = {name: {f.name: _type_name(f.type) for f in s} for name, s in schemas.items()}
    keys = [json.dumps(c) for c in columns.values()]
    common = json.loads(max(set(keys), key=keys.count))
    problems = []
    for name, cols in columns.items():
        if cols == common:
            continue
        extra = [c for c in cols if c not in common]
        missing = [c for c in common if c not in cols]
        retyped = [f"{c} ({common[c]} -> {t})" for c, t in cols.items() if common.get(c, t) != t]
        what = [
            f"{label} {items}"
            for label, items in (("extra", extra), ("missing", missing), ("retyped", retyped))
            if items
        ]
        problems.append(f"{name}: {', '.join(what)}")
    if problems:
        raise filesource.SourceCheckError(
            f"{table}: partitions differ from the others' columns ({'; '.join(problems)}). "
            "Choose the columns with columns, or their types with column_types"
        )


def replicate_partitioned(dest, table, fields, now, download, keys):
    """Check a partitioned table and update the mirror, returning its new manifest
    fields.

    Each partition is a file, <table>/<table>/<partition>.parquet. The table is
    compared and logged as a whole (one change log row per change), but only the
    partitions whose content changed are diffed and uploaded. The table's
    content_hash is the hash of its partitions' content_hashes.

    The partitions are uploaded after the change log, so a failed run can leave
    some of them unuploaded. The log's footer lists the partitions its last row
    changed: the next run uploads those the mirror is missing. If the source has
    changed since, the table fails, to be sorted out by hand.
    """
    result = {"checked": now.isoformat(timespec="seconds")}
    with tempfile.TemporaryDirectory(prefix="bcdata_replicate_") as tmpdir:
        mirror = mirror_partitions(dest, table)
        previous_meta = partitioned_state(mirror)
        if mirror:
            result.update(describe_partitioned(table, mirror, fields.get("primary_key")))
        result["source_url"] = fields["source"]
        # the catalogue record describes the table in the manifest only (not in the
        # partitions' footers). A failed lookup keeps the manifest's fields
        definition = getattr(download, "table_definition", lambda t: None)(table)
        if definition and definition.get("catalogue"):
            result.update(catalogue_fields(definition["catalogue"]))
        else:
            previous = read_manifest(dest)["tables"].get(table, {}) if "catalogue" in fields else {}
            result.update({k: previous.get(k) for k in catalogue_fields(None)})

        log_footer = dest.read_footer(*change_log_parts(table))
        change = last_change(log_footer[0]) if log_footer else None
        unpublished = unpublished_partitions(change, mirror)

        if mirror and not unpublished and source_unchanged(dest, table, download):
            log.info(f"{table}: source unchanged ({previous_meta['feature_count']} features)")
            result["status"] = "unchanged"
            return result

        names = download.partitions(table)
        if not names:
            raise filesource.SourceError(
                f"{table}: no tables in {fields['source']} match {fields['partition_tables']!r}"
            )
        new = {}
        for name in names:
            new[name] = os.path.join(tmpdir, f"current_{name}.parquet")
            download(table, out_path=new[name], partition=name)
        new_parts = {
            name: describe_partition(table, name, pq.read_metadata(path), None, None)
            for name, path in new.items()
        }
        check_partition_schemas(table, new)
        new_meta = partitioned_state(new_parts)
        result["source_checked"] = download.source_state(table)
        # keys must be unique across partitions, not just within each
        key_columns = keys.hash_columns or [keys.column]
        if not keys.allow_duplicates:
            n_duplicates = count_duplicates(list(new.values()), key_columns)
            if n_duplicates:
                raise DuplicateKeyError(
                    f"{table}: {n_duplicates} records repeat the {key_columns} values of "
                    "another record"
                )

        def upload_partitions(changed):
            uploaded = dict(mirror)
            for name, content_hash in changed.items():
                if content_hash is None:
                    dest.delete(*partition_parts(table, name))
                    uploaded.pop(name, None)
                    continue
                put = dest.upload(new[name], *partition_parts(table, name))
                uploaded[name] = {
                    **new_parts[name],
                    "size": os.path.getsize(new[name]),
                    "etag": put.get("e_tag"),
                }
            return dict(sorted(uploaded.items()))

        if unpublished:
            if new_meta["content_hash"] != change["content_hash"]:
                raise PartialUploadError(
                    f"{table}: a failed run left partitions {sorted(unpublished)} "
                    "unuploaded, and the source has changed since. The change log's last "
                    "row doesn't match the mirror: delete that row and the partitions "
                    "it changed, then check the table again"
                )
            # the source is as logged: upload the rest
            log.warning(
                f"{table}: uploading partitions {sorted(unpublished)}, logged as "
                "changed by a run that failed before uploading them"
            )
            partitions = upload_partitions(unpublished)
            result.update(describe_partitioned(table, partitions, fields.get("primary_key")))
            result.update(status="changed", changed=now.isoformat(timespec="seconds"))
            return result

        if previous_meta and previous_meta["content_hash"] == new_meta["content_hash"]:
            log.info(f"{table}: unchanged ({new_meta['feature_count']} features)")
            result["status"] = "unchanged"
            return result

        change_log = None
        if log_footer:
            change_log = read_change_log(
                dest, table, os.path.join(tmpdir, "change_log_previous.parquet")
            )
        rekeyed = check_key(table, keys, change_log, fields.get("rekey", False))
        metadata_changed = [] if previous_meta else None
        row = change_row(now, keys, rekeyed, previous_meta, new_meta, metadata_changed)
        if previous_meta is None:
            log.info(f"{table}: initial load ({new_meta['feature_count']} features)")
            row.update(kind="initial", data_changed=True)
            changed = {name: p["content_hash"] for name, p in new_parts.items()}
        else:
            row["kind"] = "changed"
            summary, changed, columns = diff_partitions(table, dest, mirror, new, keys, tmpdir)
            row.update(summary)
            row["columns_added"] = columns["added"]
            row["columns_removed"] = columns["removed"]
            row["columns_retyped"] = json.dumps(columns["retyped"]) if columns["retyped"] else None
            if columns["added"] or columns["removed"]:
                row["data_changed"] = True
            row["partitions_added"] = sorted(set(new) - set(mirror))
            row["partitions_removed"] = sorted(set(mirror) - set(new))
            row["partitions_changed"] = sorted(set(changed) & set(mirror) & set(new))
            counts = {k: summary[k] for k in ("inserted", "deleted", "updated", "duplicates")}
            log.info(f"{table}: changed {counts} in {len(changed)} partitions")

        key = key_type(next(iter(new.values())), keys)
        log_change(dest, table, tmpdir, change_log, row, key, partitions=changed)
        partitions = upload_partitions(changed)
        result.update(describe_partitioned(table, partitions, fields.get("primary_key")))
        result.update(status=row["kind"], changed=now.isoformat(timespec="seconds"))
        return result


def catalogue_fields(catalogue):
    """Manifest fields from a BC Data Catalogue record (bcdata's "catalogue")"""
    catalogue = catalogue or {}
    return {
        "title": catalogue.get("title"),
        "catalogue_url": catalogue.get("url"),
        "license": catalogue.get("license"),
        "publisher": catalogue.get("publisher"),
    }


def read_manifest(dest):
    """The destination's manifest.json, or a new (empty) one, with each table's
    replication state fields beside its others"""
    manifest = dest.read_json(MANIFEST)
    if not manifest:
        return {"manifest_version": MANIFEST_VERSION, "tables": {}}
    return _flatten_manifest(manifest, dest.url(MANIFEST))


def _flatten_manifest(manifest, location):
    """A manifest with each table's replication state fields beside its others"""
    if manifest.get("manifest_version") != MANIFEST_VERSION:
        raise ValueError(
            f"{location}: manifest_version {manifest.get('manifest_version')}, "
            f"this script writes version {MANIFEST_VERSION}"
        )
    for table, entry in manifest["tables"].items():
        manifest["tables"][table] = {**entry, **entry.pop("replication", {})}
    return manifest


def _ordered(entry):
    """A manifest entry as written: the state fields under "replication", and the
    fields in MANIFEST_FIELDS (and STATE_FIELDS) order, any others last"""
    state = {f: entry[f] for f in STATE_FIELDS if f in entry}
    entry = {k: v for k, v in entry.items() if k not in STATE_FIELDS}
    if state:
        entry["replication"] = state
    order = {f: i for i, f in enumerate(MANIFEST_FIELDS)}
    return dict(sorted(entry.items(), key=lambda kv: order.get(kv[0], len(order))))


def write_manifest(dest, manifest, now):
    manifest["updated"] = now.isoformat(timespec="seconds")
    # tables sorted by name in the file (manifest["tables"] itself isn't replaced:
    # callers hold it)
    content = {
        "manifest_version": manifest["manifest_version"],
        "updated": manifest["updated"],
        "tables": {table: _ordered(entry) for table, entry in sorted(manifest["tables"].items())},
    }
    dest.write_json(content, MANIFEST, sort_keys=False)


def run(dest, config, tables=None, force=False, now=None, download=None, table_metadata=None):
    """Replicate due tables, returning {table: error message} for tables that failed.

    tables: the tables to check if due (default: all). A manual table is due when
    named here. force: check scheduled tables even if not due (not manual tables)
    """
    # whole seconds, as the change log stores checked
    now = (now or datetime.now(tz=UTC)).replace(microsecond=0)
    selected = tables or sorted(config)
    unknown = sorted(set(selected) - set(config))
    if unknown:
        raise ConfigError(f"Not in replication.toml: {unknown}")
    manifest = read_manifest(dest)
    for path in sorted(SCHEMA_PATH.glob("*.json")):
        dest.put(path.read_bytes(), *SCHEMA_DIR, path.name)
    entries = manifest["tables"]
    # tables removed from replication.toml stay listed (their files are still in
    # the mirror), marked as no longer updated
    retired = [t for t, e in entries.items() if t not in config and e.get("replicated", True)]
    for table in retired:
        log.info(f"{table}: not in replication.toml, marked as no longer replicated")
        entries[table]["replicated"] = False
    if retired:
        write_manifest(dest, manifest, now)
    named = set(tables or [])
    due = [
        t
        for t in selected
        if (t in named if config[t]["schedule"] == "manual" else force)
        or is_due(config[t], entries.get(t), now)
    ]
    log.info(f"{len(due)} of {len(selected)} tables due")
    with tempfile.TemporaryDirectory(prefix="bc2parquet_sources_") as workdir:
        own = download is None
        if own:
            download = Download(config, workdir)
        try:
            return _run_tables(
                dest, config, run_order(config, due), manifest, now, download, table_metadata
            )
        finally:
            if own:
                download.close()


def _run_tables(dest, config, due, manifest, now, download, table_metadata):
    entries = manifest["tables"]
    failures = {}
    for table in due:
        # merge, so an unchanged check keeps the mirror file's fields and the time
        # of the last change
        entry = {**entries.get(table, {}), "replicated": True}
        try:
            entry.update(
                _replicate_with_retry(dest, table, config[table], now, download, table_metadata)
            )
            entry.pop("last_failure", None)
        except Exception as e:
            # one failing table must not stop the others
            log.exception(f"{table}: failed")
            failures[table] = f"{type(e).__name__}: {e}"
            entry["last_failure"] = {
                "time": now.isoformat(timespec="seconds"),
                "error": failures[table].splitlines()[0],
            }
        # save after every table, so progress survives a failed or cancelled run
        entries[table] = entry
        write_manifest(dest, manifest, now)
    return failures


def _replicate_with_retry(dest, table, fields, now, download, table_metadata):
    """replicate_table, retried once if the download fails its consistency check"""
    try:
        return replicate_table(dest, table, fields, now, download, table_metadata)
    except DownloadCheckError as e:
        # the source was probably edited during the download
        log.warning(f"{table}: {e} - retrying")
        return replicate_table(dest, table, fields, now, download, table_metadata)


def write_report(failures, path):
    lines = [f"`replicate.py`: {len(failures)} table(s) failed", ""]
    lines += ["| Table | Error |", "|---|---|"]
    lines += [f"| `{t}` | {e.splitlines()[0] if e else ''} |" for t, e in sorted(failures.items())]
    Path(path).write_text("\n".join(lines) + "\n")


def write_problems_report(problems, path):
    """Write config problems as a markdown report (used as the body of the CI issue)"""
    lines = [
        (f"`replicate.py --validate` found {len(problems)} problem(s) in `replication.toml`:"),
        "",
        "| Table | Problem |",
        "|---|---|",
    ]
    lines += [f"| `{table}` | {problem} |" for table, problem in problems]
    lines += [
        "",
        (
            "Update or remove the affected entries in `replication.toml`, then "
            "confirm with `python replicate.py --validate`."
        ),
    ]
    Path(path).write_text("\n".join(lines) + "\n")


def fetch_manifest(location):
    """The mirror's manifest.json, from a URL (eg the public mirror's, needing no
    credentials) or a local path, as read_manifest gives it"""
    return _flatten_manifest(filesource.read_json(location), location)


def validate(report=None, manifest=None):
    """Check the config against the live WFS, exiting EXIT_PROBLEMS_FOUND if invalid.
    manifest: the mirror's manifest.json (URL or path), so file sources unchanged
    since replication last read them aren't read again (see find_source_problems)"""
    if manifest is not None:
        try:
            manifest = fetch_manifest(manifest)
        except Exception as e:  # noqa: BLE001 - check every source instead
            log.warning(f"manifest not read, checking every file source: {e}")
            manifest = None
    problems = find_config_problems(manifest=manifest)
    for table, problem in problems:
        log.error(f"{table}: {problem}")
    if problems:
        if report:
            write_problems_report(problems, report)
        log.error(f"{len(problems)} problem(s) found in replication.toml")
        sys.exit(EXIT_PROBLEMS_FOUND)
    log.info(f"Validated replication config for {len(load_config())} tables")


def write_failed_tables(failures, path):
    """Write the failed tables' names, comma separated (as --tables takes them)"""
    Path(path).write_text(",".join(sorted(failures)) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--dest",
        default=os.environ.get(DEST_ENV),
        help=f"destination URI (default: ${DEST_ENV})",
    )
    parser.add_argument(
        "--tables",
        help="comma separated tables to check if due (default: all). Named manual tables are due",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="check scheduled tables even if not due (manual tables: name them in --tables)",
    )
    parser.add_argument(
        "--report",
        help="write failures (with --validate: problems found) to this markdown file",
    )
    parser.add_argument(
        "--failed-tables",
        help="write the failed tables to this file, comma separated (for --tables)",
    )
    parser.add_argument(
        "--validate",
        action="store_true",
        help="check replication.toml against the live WFS, instead of replicating",
    )
    parser.add_argument(
        "--manifest",
        help="with --validate: the mirror's manifest.json (URL or path), to read only "
        "the file sources that changed since they were replicated",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(
        stream=sys.stderr, level=logging.DEBUG if args.verbose else logging.INFO, format=LOG_FORMAT
    )
    if args.validate:
        validate(args.report, args.manifest)
        return
    if not args.dest:
        parser.error(f"no destination: use --dest or set ${DEST_ENV}")
    config = load_config()
    tables = [t.strip().lower() for t in args.tables.split(",")] if args.tables else None
    failures = run(Destination(args.dest), config, tables=tables, force=args.force)
    if failures:
        for table, error in sorted(failures.items()):
            log.error(f"{table}: {error}")
        if args.report:
            write_report(failures, args.report)
        if args.failed_tables:
            write_failed_tables(failures, args.failed_tables)
        sys.exit(1)


if __name__ == "__main__":
    main()
