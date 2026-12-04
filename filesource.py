"""Write a table from a zip file (eg FWA_BC.zip) holding a file geodatabase or a
GeoPackage, FlatGeobuf or GeoJSON file to a GeoParquet 2.0 file, in the format
bcdata.to_parquet writes WFS tables, so that replicate.py handles both alike.

The table is read and sorted with DuckDB (its spatial extension reads the source
with GDAL) and written with pyarrow, in the format bcdata.to_parquet
writes:

- the native Parquet GEOMETRY type (CRS as PROJJSON) plus GeoParquet "geo" metadata
- rows sorted by the Hilbert key of each geometry's bbox midpoint (ties, and tables
  without geometry, by the table's key), in row groups of ROW_GROUP_SIZE
- zstd compression, and gdal:schema "fid" for an integer primary key

Column names are lowercased and the geometry column is named "geometry". The columns
a file geodatabase maintains from the geometry (eg GEOMETRY_Length, Shape_Area) are
left out. Other columns keep the source's types, unless given a type (column_types:
eg the Freshwater Atlas stores its ids as doubles). Casts are checked: a value that
doesn't fit the type (eg 1.5 as an integer) fails the table. Geometries are written
as the source stores them (no repair, measures kept).

The footer's "bcdata" metadata (FOOTER_KEY) describes the file as bcdata's does:
the source, the feature count, the download time, the primary key, and the
schema_hash and content_hash, computed as bcdata computes them (so they depend only
on the data). The private bcdata helpers this needs are copied here (bcdata stays a
WFS client, with no public writer for other sources).
"""

import errno
import functools
import hashlib
import json
import logging
import os
import shutil
import socket
import tempfile
import zipfile
from datetime import UTC, datetime

import duckdb
import geoarrow.pyarrow as ga
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyogrio
import pyproj
import requests
import stamina
from bcdata.parquet import ZSTD_LEVEL
from bcdata.wfs import REQUEST_TIMEOUT, RETRY_POLICY, RETRYABLE_STATUS_CODES

log = logging.getLogger("replicate.filesource")

# Requests for sources are made as bcdata makes requests to DataBC services:
# connections from GitHub-hosted runners to BC government servers are at times
# silently dropped (bcdata_py #264). A connect timeout (REQUEST_TIMEOUT: 30s, rather
# than the ~2 minutes before Linux gives up) and retries on a fresh connection with
# waits growing from 5s to a minute (RETRY_POLICY: 8 attempts, at most 10 minutes)
# get past them.
#
# GDAL's /vsicurl (sources read in place, for checks):
# - starts with a HEAD request, which some servers (eg pub.data.gov.bc.ca) answer
#   with 404: use GET requests only
# - has no connect timeout by default
# - doesn't retry a dropped connection (GDAL_HTTP_MAX_RETRY covers HTTP status codes
#   only), and reports it as "Path does not exist": see remote_gdal_path
pyogrio.set_gdal_config_options(
    {"CPL_VSIL_CURL_USE_HEAD": "NO", "GDAL_HTTP_CONNECTTIMEOUT": str(REQUEST_TIMEOUT[0])}
)

# the same key as bcdata.to_parquet's, so every mirror file is read alike (the
# GeoParquet "geo" metadata's creator names the writer)
FOOTER_KEY = "bcdata"
GEOMETRY_COLUMN = "geometry"
GEOPARQUET_VERSION = "2.0.0"
SRID = 3005
ROW_GROUP_SIZE = 50000
BATCH_SIZE = 65536
# Hilbert curve domain, as bcdata.parquet (approximate extent of BC in BC Albers:
# features outside it are clamped to its edge). DuckDB's ST_Hilbert uses 16 bits per
# axis, as bcdata's (geopandas' hilbert_distance, level 16): the keys are the same
BC_BOUNDS = (200000.0, 300000.0, 1900000.0, 1750000.0)
# the staging file's geometry: the native Parquet GEOMETRY type (DuckDB writes it
# only when asked)
_GEO_OPTION = ", GEOPARQUET_VERSION 'V2'"
# columns a file geodatabase maintains from the geometry, named after the geometry
# column (lowercase)
GEOMETRY_DERIVED = ("_length", "_area")

_DUCKDB_GEOMETRY_TYPES = {
    "POINT": "Point",
    "LINESTRING": "LineString",
    "POLYGON": "Polygon",
    "MULTIPOINT": "MultiPoint",
    "MULTILINESTRING": "MultiLineString",
    "MULTIPOLYGON": "MultiPolygon",
    "GEOMETRYCOLLECTION": "GeometryCollection",
}

CHUNK_SIZE = 8 * 1024 * 1024


class SourceError(RuntimeError):
    """A source can't be read as configured (missing table, column, password, ...)"""


class SourceCheckError(ValueError):
    """A source table fails a check (a missing or duplicated primary key)"""


# ---------------------------------------------------------------------------
# sources: zip files, at a URL or a local path
# ---------------------------------------------------------------------------


def _is_url(source):
    return source.startswith(("http://", "https://"))


def _local_path(source):
    return source.removeprefix("file://")


@functools.cache
def _session():
    """A requests.Session for sources, reusing connections (sources are requested
    from one thread)"""
    return requests.Session()


def _network_unavailable(exc):
    """Whether exc shows this machine has no usable network: a DNS lookup failed or
    no network is reachable, rather than a server not answering (as bcdata.wfs's,
    which says more). The causes are found by walking the exception chain"""
    seen = set()
    stack = [exc]
    while stack:
        e = stack.pop()
        if e is None or id(e) in seen:
            continue
        seen.add(id(e))
        if isinstance(e, socket.gaierror):
            return True
        if isinstance(e, OSError) and e.errno == errno.ENETUNREACH:
            return True
        stack += [getattr(e, "reason", None), e.__cause__, e.__context__]
        stack += [a for a in getattr(e, "args", ()) if isinstance(a, BaseException)]
    return False


def _retryable(exc):
    """Whether a failed request for a source is worth retrying: a connection error,
    a timeout or a connection dropped during a download, or a 429 or 5xx response.
    Not with no network, or for other responses (eg 404: a wrong URL)"""
    if _network_unavailable(exc):
        log.error(f"no network, not retrying: {exc!r}")
        return False
    if isinstance(exc, requests.HTTPError):
        retry = exc.response is not None and exc.response.status_code in RETRYABLE_STATUS_CODES
    else:
        retry = isinstance(
            exc,
            (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError),
        )
    if retry:
        log.warning(f"request for a source failed, retrying: {exc!r}")
    return retry


def _gdal_read_failed(exc):
    """Whether a failed GDAL read of a source at a URL is worth retrying. GDAL
    reports a dropped connection as a missing path (FileNotFoundError); callers
    check the URL exists first, so a wrong URL fails without retries"""
    if isinstance(exc, FileNotFoundError):
        log.warning(f"reading a source failed, retrying: {exc}")
        return True
    return False


def source_info(source):
    """Identify the current version of a source without downloading it: its ETag
    and Last-Modified (a local file: its size and modification time)"""
    if _is_url(source):
        return _url_info(source)
    stat = os.stat(_local_path(source))
    return {
        "etag": f"{stat.st_size}-{stat.st_mtime_ns}",
        "last_modified": datetime.fromtimestamp(stat.st_mtime, tz=UTC).isoformat(),
    }


# single-file formats GDAL reads, by extension (lowercase)
FILE_FORMATS = (".gpkg", ".fgb", ".geojson")


def _dataset_name(names, source):
    """The one dataset in a zip file's names, as a path in the zip: a file
    geodatabase (a folder ending .gdb) or a file of FILE_FORMATS. macOS's __MACOSX
    copies are ignored"""
    datasets = set()
    for n in names:
        parts = n.split("/")
        if parts[0] == "__MACOSX" or not parts[-1]:  # a folder's own entry
            continue
        gdb = next((i for i, p in enumerate(parts[:-1]) if p.lower().endswith(".gdb")), None)
        if gdb is not None:
            datasets.add("/".join(parts[: gdb + 1]))
        elif parts[-1].lower().endswith(FILE_FORMATS):
            datasets.add(n)
    if len(datasets) != 1:
        raise SourceError(
            f"{source}: expected one .gdb folder or {'/'.join(FILE_FORMATS)} file in the "
            f"zip, found {sorted(datasets)}"
        )
    return datasets.pop()


def remote_gdal_path(source):
    """GDAL path of the dataset in a zip at a URL, read in place (for checks: only
    the parts read are downloaded). Encrypted zips can be listed, not read"""
    if _is_url(source):
        # a missing source (eg 404) fails here, so the listing is retried only for
        # failed connections
        _url_info(source)
        zip_path = f"/vsizip//vsicurl/{source}"
        list_zip = stamina.retry(on=_gdal_read_failed, **RETRY_POLICY)(pyogrio.vsi_listtree)
    else:
        zip_path = f"/vsizip/{_local_path(source)}"
        list_zip = pyogrio.vsi_listtree
    try:
        names = [n.removeprefix(zip_path + "/") for n in list_zip(zip_path)]
    except NotADirectoryError:  # GDAL opens a zip holding one file as that file
        return zip_path
    return f"{zip_path}/{_dataset_name(names, source)}"


class Sources:
    """The source zip files of one run, downloaded to workdir.

    One source is kept at a time: tables sharing a source should be processed
    together (replicate.run orders them so), and each download is replaced by the
    next, so disk use stays at about one source.
    """

    def __init__(self, workdir):
        self.workdir = workdir
        self.current = None  # (source, password_env, gdal path, source info)

    def open(self, source, password_env=None):
        """(GDAL path of the source's dataset, source_info), downloading the
        source unless it is the current one"""
        if self.current and self.current[:2] == (source, password_env):
            return self.current[2:4]
        self.close()
        folder = tempfile.mkdtemp(prefix="source_", dir=self.workdir)
        info = source_info(source)
        if _is_url(source):
            zip_path = os.path.join(folder, os.path.basename(source.split("?")[0]) or "source.zip")
            _download(source, zip_path)
        else:
            zip_path = _local_path(source)
        with zipfile.ZipFile(zip_path) as zf:
            dataset = _dataset_name(zf.namelist(), source)
            if password_env:
                # GDAL can't read encrypted zips: extract the dataset
                password = os.environ.get(password_env)
                if not password:
                    raise SourceError(f"{source}: no password, set ${password_env}")
                members = [n for n in zf.namelist() if n == dataset or n.startswith(dataset + "/")]
                try:
                    zf.extractall(os.path.join(folder, "extract"), members, pwd=password.encode())
                except RuntimeError as e:  # zipfile's error for a wrong password
                    raise SourceError(f"{source}: can't extract, wrong password? ({e})") from e
                path = os.path.join(folder, "extract", dataset)
            else:
                path = f"/vsizip/{zip_path}/{dataset}"
        if password_env and _is_url(source):
            # extracted: the download isn't needed (a local source is left alone)
            os.remove(zip_path)
        self.current = (source, password_env, path, info, folder)
        return path, info

    def close(self):
        if self.current:
            shutil.rmtree(self.current[-1], ignore_errors=True)
            self.current = None


@stamina.retry(on=_retryable, **RETRY_POLICY)
def _url_info(url):
    """source_info of a URL"""
    # a GET for the first byte, not a HEAD: some servers (eg pub.data.gov.bc.ca)
    # answer HEAD with 404. The body isn't read
    with _session().get(
        url, headers={"Range": "bytes=0-0"}, stream=True, timeout=REQUEST_TIMEOUT
    ) as r:
        r.raise_for_status()
        return {"etag": r.headers.get("ETag"), "last_modified": r.headers.get("Last-Modified")}


@stamina.retry(on=_retryable, **RETRY_POLICY)
def _download(url, path):
    """Download url to path. A retry downloads the whole file again"""
    log.info(f"downloading {url}")
    with _session().get(url, stream=True, timeout=REQUEST_TIMEOUT) as r:
        r.raise_for_status()
        expected = r.headers.get("Content-Length")
        size = 0
        with open(path, "wb") as f:
            for chunk in r.iter_content(CHUNK_SIZE):
                f.write(chunk)
                size += len(chunk)
    if expected is not None and size != int(expected):
        raise SourceError(f"{url}: downloaded {size} bytes, expected {expected}")


# ---------------------------------------------------------------------------
# reading a source table
# ---------------------------------------------------------------------------


def list_tables(gdal_path):
    """Names of the source's tables"""
    return [name for name, _ in pyogrio.list_layers(gdal_path)]


def find_table(gdal_path, source_table):
    """The source's name for a table, matched case-insensitively"""
    names = list_tables(gdal_path)
    matches = [n for n in names if n.lower() == source_table.lower()]
    if not matches:
        raise SourceError(f"{gdal_path}: no table {source_table}")
    return matches[0]


def table_columns(gdal_path, source_table):
    """{lowercase column name: source column name} of a source table (without the
    columns the geodatabase derives from the geometry), and whether it has a geometry"""
    info = pyogrio.read_info(gdal_path, layer=find_table(gdal_path, source_table))
    spatial = info["geometry_type"] is not None
    derived = set()
    if spatial:
        names = {(info.get("geometry_name") or "shape").lower(), "shape"}
        derived = {n + suffix for n in names for suffix in GEOMETRY_DERIVED}
    columns = {f.lower(): f for f in info["fields"] if f.lower() not in derived}
    return columns, spatial


def arrow_type(name):
    """The arrow type of a column_types value (an arrow type alias, eg "int32")"""
    try:
        return pa.type_for_alias(name)
    except (ValueError, KeyError) as e:
        raise ValueError(f"unknown type {name!r}") from e


def connect(temp_directory=None):
    """A DuckDB connection with the spatial extension loaded (installed if needed)"""
    config = {"temp_directory": temp_directory} if temp_directory else {}
    con = duckdb.connect(config=config)
    try:
        con.load_extension("spatial")
    except duckdb.Error:
        con.install_extension("spatial")
        con.load_extension("spatial")
    return con


# ---------------------------------------------------------------------------
# hashing and metadata, as bcdata.parquet
# ---------------------------------------------------------------------------


def _quote(name):
    return '"' + name.replace('"', '""') + '"'


def _literal(value):
    """A SQL string literal"""
    return "'" + str(value).replace("'", "''") + "'"


def schema_hash(fields):
    """sha256 of column names and types"""
    canonical = [
        [f.name, f"geometry(wkb,EPSG:{SRID})" if f.name == GEOMETRY_COLUMN else str(f.type)]
        for f in fields
    ]
    return "sha256:" + hashlib.sha256(json.dumps(canonical).encode()).hexdigest()


class ContentHasher:
    """Hash every value of every column, independent of how rows are chunked (as
    bcdata.parquet's, which hashes the types WFS tables have; temporal and boolean
    columns are hashed here too, as their integer values)"""

    def __init__(self, schema_hash, fields):
        self.schema_hash = schema_hash
        self.names = [f.name for f in fields]
        self.streams = {}

    def _update(self, name, kind, data):
        key = (name, kind)
        if key not in self.streams:
            self.streams[key] = hashlib.sha256()
        self.streams[key].update(data)

    def update(self, table):
        for name in self.names:
            arr = table.column(name).combine_chunks()
            if isinstance(arr.type, pa.ExtensionType):
                arr = arr.storage
            self._update(name, "valid", arr.is_valid().to_numpy(zero_copy_only=False).tobytes())
            t = arr.type
            if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t):
                arr = arr.cast(pa.large_string()).fill_null("")
            elif pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_binary_view(t):
                arr = arr.cast(pa.large_binary()).fill_null(b"")
            elif pa.types.is_date32(t) or pa.types.is_time32(t):
                arr = arr.cast(pa.int32()).fill_null(0)
            elif pa.types.is_timestamp(t) or pa.types.is_date64(t) or pa.types.is_time64(t):
                arr = arr.cast(pa.int64()).fill_null(0)
            elif pa.types.is_boolean(t):
                arr = arr.cast(pa.int8()).fill_null(0)
            elif pa.types.is_integer(t) or pa.types.is_floating(t):
                arr = arr.fill_null(0)
            else:
                raise TypeError(f"Cannot hash column {name} of type {t}")
            if pa.types.is_large_string(arr.type) or pa.types.is_large_binary(arr.type):
                buffers = arr.buffers()
                offsets = np.frombuffer(buffers[1], dtype=np.int64)[
                    arr.offset : arr.offset + len(arr) + 1
                ]
                self._update(name, "lengths", np.diff(offsets).tobytes())
                if buffers[2] is not None and len(arr):
                    self._update(name, "data", memoryview(buffers[2])[offsets[0] : offsets[-1]])
            else:
                self._update(name, "values", arr.to_numpy(zero_copy_only=False).tobytes())

    def hexdigest(self):
        h = hashlib.sha256(self.schema_hash.encode())
        for name in self.names:
            for kind in ("valid", "values", "lengths", "data"):
                h.update(f"{name}:{kind}:".encode())
                if (name, kind) in self.streams:
                    h.update(self.streams[(name, kind)].digest())
        return "sha256:" + h.hexdigest()


def _geo_metadata(crs_json, geometry_types, bbox):
    column = {"encoding": "WKB", "crs": crs_json, "geometry_types": sorted(geometry_types)}
    if bbox is not None:  # optional, but must have 4 (or 6) values when present
        column["bbox"] = [float(v) for v in bbox]
    return {
        "version": GEOPARQUET_VERSION,
        "primary_column": GEOMETRY_COLUMN,
        "columns": {GEOMETRY_COLUMN: column},
        "creator": {"library": "bc2parquet"},
    }


# ---------------------------------------------------------------------------
# writing
# ---------------------------------------------------------------------------


def _describe(table_definition, selected):
    """The footer's description, comments, column descriptions and catalogue record"""
    definition = table_definition or {}
    return {
        "description": definition.get("description"),
        "comments": definition.get("comments"),
        "columns": {
            c["column_name"].lower(): c.get("column_comments")
            for c in definition.get("schema") or []
            if c.get("column_name") and c["column_name"].lower() in selected
        },
        "catalogue": definition.get("catalogue"),
    }


def _check_crs(crs, source):
    if not crs:
        raise SourceError(f"{source}: the table has a geometry but no CRS")
    if pyproj.CRS.from_user_input(crs).to_epsg() != SRID:
        raise SourceError(f"{source}: CRS {crs} is not EPSG:{SRID} (BC Albers)")


def _check_primary_key(con, relation, primary_key, source):
    pk = _quote(primary_key)
    nulls, dupes = con.sql(
        f"SELECT count(*) - count({pk}), count({pk}) - count(DISTINCT {pk}) FROM {relation}"
    ).fetchall()[0]
    if nulls:
        raise SourceCheckError(f"{source}: {nulls} records have no {primary_key}")
    if dupes:
        raise SourceCheckError(f"{source}: {dupes} duplicated values in {primary_key}")


def to_parquet(
    gdal_path,
    source_table,
    out_path,
    *,
    name,
    provenance,
    primary_key=None,
    hash_columns=None,
    allow_duplicates=False,
    columns=None,
    column_types=None,
    table_definition=None,
):
    """Write a source table to a GeoParquet 2.0 file, returning out_path.

    name: the table's name in the mirror (recorded as "source" in the footer).
    provenance: further footer fields describing the source (eg source_url,
    source_etag). primary_key: checked (not null, unique) and recorded. Or
    hash_columns: the columns a key is generated from (by replicate.py, which checks
    they are unique unless allow_duplicates). One of the two is needed: the key breaks
    ties in the row order, so the order (and the content hash) is the same on every
    run whatever the source's order. With allow_duplicates, rows with the same key are
    ordered by their other columns. columns:
    lowercase names of the columns to write (default all), in the source's order.
    column_types: {column: arrow type alias (eg "int32")} to cast columns to.
    table_definition: a BC Data Catalogue record (bcdata.bcdc.get_table_definition),
    to describe the table and its columns in the footer as bcdata does.
    """
    column_types = column_types or {}
    layer = find_table(gdal_path, source_table)
    info = pyogrio.read_info(gdal_path, layer=layer)
    available, spatial = table_columns(gdal_path, layer)
    if GEOMETRY_COLUMN in available:
        raise SourceError(f"{gdal_path} {layer}: has a column named {GEOMETRY_COLUMN}")
    if columns is not None:
        missing = [c for c in columns if c not in available]
        if missing:
            raise SourceError(f"{gdal_path} {layer}: no columns {missing}")
        selected = [c for c in available if c in columns]
    else:
        selected = list(available)
    if bool(primary_key) == bool(hash_columns):
        raise SourceError(f"{gdal_path} {layer}: give primary_key or hash_columns")
    if primary_key and primary_key not in selected:
        raise SourceError(f"{gdal_path} {layer}: no primary key column {primary_key}")
    if hash_columns:
        written = selected + ([GEOMETRY_COLUMN] if spatial else [])
        missing = [c for c in hash_columns if c not in written]
        if missing:
            raise SourceError(f"{gdal_path} {layer}: no hash_columns {missing}")
        order_by = list(hash_columns)
        if allow_duplicates:
            # rows with the same key: by every other column
            order_by += [c for c in written if c not in order_by]
    else:
        order_by = [primary_key]
    untyped = [c for c in column_types if c not in selected]
    if untyped:
        raise SourceError(f"{gdal_path} {layer}: column_types for missing columns {untyped}")
    if spatial:
        _check_crs(info["crs"], f"{gdal_path} {layer}")

    with (
        tempfile.TemporaryDirectory(prefix="bc2parquet_") as tmpdir,
        connect(os.path.join(tmpdir, "duckdb")) as con,
    ):
        staging = os.path.join(tmpdir, "staging.parquet")
        n_features = _stage(con, gdal_path, layer, selected, available, spatial, order_by, staging)
        log.info(f"read {n_features} features from {layer}")
        source = f"read_parquet({_literal(staging)})"
        if primary_key and n_features:
            _check_primary_key(con, source, primary_key, f"{gdal_path} {layer}")
        staged = pq.read_schema(staging)
        fields = [
            pa.field(c, arrow_type(column_types[c]) if c in column_types else staged.field(c).type)
            for c in selected
        ]
        metadata = {}
        if spatial:
            crs_json = pyproj.CRS.from_epsg(SRID).to_json_dict()
            fields.append(pa.field(GEOMETRY_COLUMN, ga.wkb().with_crs(json.dumps(crs_json))))
            geometry_types, bbox = _geometry_summary(con, source)
            metadata["geo"] = json.dumps(_geo_metadata(crs_json, geometry_types, bbox))
        pk_field = next((f for f in fields if f.name == primary_key), None)
        if pk_field is not None and pa.types.is_integer(pk_field.type):
            metadata["gdal:schema"] = json.dumps({"fid": primary_key})
        schema = pa.schema(fields).with_metadata(metadata)
        footer = {
            "source": name,
            "source_table": layer,
            **provenance,
            "feature_count": n_features,
            "downloaded": datetime.now(tz=UTC).isoformat(timespec="seconds"),
            "primary_key": primary_key,
            "columns_selected": columns,
            "column_types": column_types or None,
            # as bcdata's footer, from the catalogue record if given
            **_describe(table_definition, selected),
            "schema_hash": schema_hash(fields),
        }
        # the content hash is of the rows as written: each batch is hashed as it is
        # written
        hasher = ContentHasher(footer["schema_hash"], fields)
        final = os.path.join(tmpdir, "final.parquet")
        batches = pq.ParquetFile(staging).iter_batches(BATCH_SIZE)
        with pq.ParquetWriter(
            final, schema, compression="zstd", compression_level=ZSTD_LEVEL
        ) as writer:
            _write_row_groups(batches, schema, writer, hasher)
            footer["content_hash"] = hasher.hexdigest()
            writer.add_key_value_metadata({FOOTER_KEY: json.dumps(footer)})
        shutil.move(final, out_path)
    return out_path


def _stage(con, gdal_path, layer, selected, available, spatial, order_by, staging):
    """Write the source table to a staging parquet file in the mirror's row order
    (lowercase columns, the geometry as "geometry"), returning the feature count.

    Rows are sorted by the Hilbert key of each geometry's bbox midpoint over a fixed
    BC extent, as bcdata.parquet sorts them (missing and empty geometries last), and
    then by order_by (lowercase column names; "geometry" by its WKB)."""
    read = f"ST_Read({_literal(gdal_path)}, layer={_literal(layer)})"
    exprs = [f"{_quote(available[c])} AS {_quote(c)}" for c in selected]
    order = []
    if spatial:
        types = dict(
            con.sql(
                f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {read})"
            ).fetchall()
        )
        geometry = [c for c, t in types.items() if t.startswith("GEOMETRY")]
        if len(geometry) != 1:
            raise SourceError(
                f"{gdal_path} {layer}: expected one geometry column, found {geometry}"
            )
        g = _quote(geometry[0])
        exprs.append(f"{g} AS {_quote(GEOMETRY_COLUMN)}")
        x0, y0, x1, y1 = BC_BOUNDS
        box = f"{{'min_x': {x0}, 'min_y': {y0}, 'max_x': {x1}, 'max_y': {y1}}}::BOX_2D"
        x = f"greatest(least((ST_XMin({g}) + ST_XMax({g})) / 2, {x1}), {x0})"
        y = f"greatest(least((ST_YMin({g}) + ST_YMax({g})) / 2, {y1}), {y0})"
        hilbert = f"CASE WHEN {g} IS NULL OR ST_IsEmpty({g}) THEN NULL ELSE ST_Hilbert({x}, {y}, {box}) END"
        order.append(f"{hilbert} NULLS LAST")
    order += [f"ST_AsWKB({g})" if c == GEOMETRY_COLUMN else _quote(available[c]) for c in order_by]
    con.sql(
        f"COPY (SELECT {', '.join(exprs)} FROM {read} ORDER BY {', '.join(order)}) "
        f"TO {_literal(staging)} (FORMAT parquet, COMPRESSION lz4{_GEO_OPTION})"
    )
    return pq.read_metadata(staging).num_rows


def _geometry_summary(con, source):
    """(GeoParquet geometry type names, bbox) of the present geometries"""
    g = _quote(GEOMETRY_COLUMN)
    present = f"WHERE {g} IS NOT NULL AND NOT ST_IsEmpty({g})"
    combos = con.sql(
        f"SELECT DISTINCT ST_GeometryType({g}), ST_HasZ({g}), ST_HasM({g}) FROM {source} {present}"
    ).fetchall()
    types = set()
    for type_name, has_z, has_m in combos:
        suffix = ("Z" if has_z else "") + ("M" if has_m else "")
        types.add(_DUCKDB_GEOMETRY_TYPES[type_name] + (f" {suffix}" if suffix else ""))
    bbox = con.sql(
        f"SELECT min(ST_XMin({g})), min(ST_YMin({g})), max(ST_XMax({g})), max(ST_YMax({g})) "
        f"FROM {source} {present}"
    ).fetchall()[0]
    return types, None if bbox[0] is None else list(bbox)


def _write_row_groups(batches, schema, writer, hasher):
    """Write the sorted rows in row groups of ROW_GROUP_SIZE, cast to the schema's
    types, hashing each table as it is written"""
    geometry = schema.field(GEOMETRY_COLUMN) if GEOMETRY_COLUMN in schema.names else None

    def finalize(batch):
        arrays = []
        for field in schema:
            arr = batch.column(field.name)
            if geometry is not None and field.name == GEOMETRY_COLUMN:
                if isinstance(arr.type, pa.ExtensionType):
                    arr = arr.storage
                arr = pa.ExtensionArray.from_storage(field.type, arr.cast(pa.binary()))
            elif arr.type != field.type:
                try:  # checked: fails on a value the type can't hold
                    arr = arr.cast(field.type, safe=True)
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
                    raise SourceCheckError(
                        f"{field.name}: can't be written as {field.type}: {e}"
                    ) from e
            arrays.append(arr)
        return pa.Table.from_arrays(arrays, schema=schema)

    def write(table):
        hasher.update(table)
        writer.write_table(table)

    pending, pending_rows = [], 0
    for batch in batches:
        pending.append(finalize(batch))
        pending_rows += batch.num_rows
        if pending_rows >= ROW_GROUP_SIZE:
            chunk = pa.concat_tables(pending).combine_chunks()
            while chunk.num_rows >= ROW_GROUP_SIZE:
                write(chunk.slice(0, ROW_GROUP_SIZE))
                chunk = chunk.slice(ROW_GROUP_SIZE)
            pending, pending_rows = [chunk], chunk.num_rows
    if pending_rows:
        write(pa.concat_tables(pending).combine_chunks())
