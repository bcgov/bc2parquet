"""Write a table from a file geodatabase in a zip file (eg FWA_BC.zip) to a GeoParquet
2.0 file, in the format bcdata.to_parquet writes WFS tables, so that replicate.py
handles both alike.

The table is read with GDAL (pyogrio) and written with pyarrow, as bcdata.to_parquet
writes:

- the native Parquet GEOMETRY type (CRS as PROJJSON) plus GeoParquet "geo" metadata
- rows sorted by the Hilbert key of each geometry's bbox midpoint (ties, and tables
  without geometry, in the source's order), in row groups of ROW_GROUP_SIZE
- zstd compression, and gdal:schema "fid" for an integer primary key

Column names are lowercased and the geometry column is named "geometry". The columns
the geodatabase maintains from the geometry (eg GEOMETRY_Length, Shape_Area) are
left out. Other columns keep the source's types, unless given a type (column_types:
eg the Freshwater Atlas stores its ids as doubles). Casts are checked: a value that
doesn't fit the type (eg 1.5 as an integer) fails the table.

The footer's "bcdata" metadata (FOOTER_KEY) describes the file as bcdata's does:
the source, the feature count, the download time, the primary key, and the
schema_hash and content_hash, computed as bcdata computes them (so they depend only
on the data). The private bcdata helpers this needs are copied here (bcdata stays a
WFS client, with no public writer for other sources).
"""

import hashlib
import io
import json
import logging
import os
import shutil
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
import shapely
from bcdata.parquet import ZSTD_LEVEL
from geopandas import GeoSeries

log = logging.getLogger("replicate.filesource")

# the same key as bcdata.to_parquet's, so every mirror file is read alike (the
# GeoParquet "geo" metadata's creator names the writer)
FOOTER_KEY = "bcdata"
GEOMETRY_COLUMN = "geometry"
GEOPARQUET_VERSION = "2.0.0"
SRID = 3005
ROW_GROUP_SIZE = 50000
BATCH_SIZE = 65536
# Hilbert curve domain and level, as bcdata.parquet (approximate extent of BC in BC
# Albers: features outside it are clamped to its edge)
BC_BOUNDS = (200000.0, 300000.0, 1900000.0, 1750000.0)
HILBERT_LEVEL = 16
NULL_HILBERT = 2 ** (2 * HILBERT_LEVEL)  # sorts missing/empty geometries last
_HILBERT = "__bc2parquet_hilbert"
_SEQ = "__bc2parquet_seq"
# columns a file geodatabase maintains from the geometry, named after the geometry
# column (lowercase)
GEOMETRY_DERIVED = ("_length", "_area")

GEOMETRY_TYPE_NAMES = {
    0: "Point",
    1: "LineString",
    2: "LineString",  # LinearRing
    3: "Polygon",
    4: "MultiPoint",
    5: "MultiLineString",
    6: "MultiPolygon",
    7: "GeometryCollection",
}

HTTP_TIMEOUT = 60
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


def source_info(source):
    """Identify the current version of a source without downloading it: its ETag
    and Last-Modified (a local file: its size and modification time)"""
    if _is_url(source):
        r = requests.head(source, timeout=HTTP_TIMEOUT, allow_redirects=True)
        r.raise_for_status()
        return {"etag": r.headers.get("ETag"), "last_modified": r.headers.get("Last-Modified")}
    stat = os.stat(_local_path(source))
    return {
        "etag": f"{stat.st_size}-{stat.st_mtime_ns}",
        "last_modified": datetime.fromtimestamp(stat.st_mtime, tz=UTC).isoformat(),
    }


class _HTTPRangeFile(io.RawIOBase):
    """A remote file read with HTTP range requests, for zipfile to list a remote zip
    (it reads only the central directory at the end of the file)"""

    def __init__(self, url):
        self.url = url
        r = requests.head(url, timeout=HTTP_TIMEOUT, allow_redirects=True)
        r.raise_for_status()
        if "Content-Length" not in r.headers:
            raise SourceError(f"{url}: no Content-Length, can't be read in place")
        self.size = int(r.headers["Content-Length"])
        self.pos = 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.pos, io.SEEK_END: self.size}[whence]
        self.pos = base + offset
        return self.pos

    def readinto(self, buffer):
        end = min(self.pos + len(buffer), self.size)
        if end <= self.pos:
            return 0
        r = requests.get(
            self.url, headers={"Range": f"bytes={self.pos}-{end - 1}"}, timeout=HTTP_TIMEOUT
        )
        r.raise_for_status()
        if r.status_code != 206:  # the whole file, not the range
            raise SourceError(f"{self.url}: the server ignores range requests")
        data = r.content[: end - self.pos]
        buffer[: len(data)] = data
        self.pos += len(data)
        return len(data)


def _gdb_name(names, source):
    """The one file geodatabase (folder ending .gdb) in a zip file's names"""
    paths = set()
    for n in names:
        parts = n.split("/")
        for i, part in enumerate(parts[:-1]):
            if part.lower().endswith(".gdb"):
                paths.add("/".join(parts[: i + 1]))
                break
    if len(paths) != 1:
        raise SourceError(f"{source}: expected one .gdb folder in the zip, found {sorted(paths)}")
    return paths.pop()


def remote_gdal_path(source):
    """GDAL path of the geodatabase in a zip at a URL, read in place (for checks:
    only the parts read are downloaded). Encrypted zips can be listed, not read"""
    if _is_url(source):
        with zipfile.ZipFile(_HTTPRangeFile(source)) as zf:
            return f"/vsizip//vsicurl/{source}/{_gdb_name(zf.namelist(), source)}"
    with zipfile.ZipFile(_local_path(source)) as zf:
        return f"/vsizip/{_local_path(source)}/{_gdb_name(zf.namelist(), source)}"


def is_encrypted(source):
    """Whether a zip file's entries are encrypted (need a password)"""
    opener = _HTTPRangeFile(source) if _is_url(source) else _local_path(source)
    with zipfile.ZipFile(opener) as zf:
        return any(i.flag_bits & 0x1 for i in zf.infolist())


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
        """(GDAL path of the source's geodatabase, source_info), downloading the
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
            gdb = _gdb_name(zf.namelist(), source)
            if password_env:
                # GDAL can't read encrypted zips: extract the geodatabase
                password = os.environ.get(password_env)
                if not password:
                    raise SourceError(f"{source}: no password, set ${password_env}")
                members = [n for n in zf.namelist() if n.startswith(gdb + "/")]
                try:
                    zf.extractall(os.path.join(folder, "extract"), members, pwd=password.encode())
                except RuntimeError as e:  # zipfile's error for a wrong password
                    raise SourceError(f"{source}: can't extract, wrong password? ({e})") from e
                path = os.path.join(folder, "extract", gdb)
            else:
                path = f"/vsizip/{zip_path}/{gdb}"
        self.current = (source, password_env, path, info, folder)
        return path, info

    def close(self):
        if self.current:
            shutil.rmtree(self.current[-1], ignore_errors=True)
            self.current = None


def _download(url, path):
    log.info(f"downloading {url}")
    with requests.get(url, stream=True, timeout=HTTP_TIMEOUT) as r:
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


# ---------------------------------------------------------------------------
# hashing and metadata, as bcdata.parquet
# ---------------------------------------------------------------------------


def _quote(name):
    return '"' + name.replace('"', '""') + '"'


def _geometry_type_name(type_id, has_z, has_m):
    suffix = ("Z" if has_z else "") + ("M" if has_m else "")
    return GEOMETRY_TYPE_NAMES[type_id] + (f" {suffix}" if suffix else "")


def geometry_summary(geoms, present):
    """(set of GeoParquet geometry type names, bounds) of the present geometries"""
    if not present.any():
        return set(), None
    g = geoms[present]
    combos = zip(
        shapely.get_type_id(g).tolist(), shapely.has_z(g).tolist(), shapely.has_m(g).tolist()
    )
    return {_geometry_type_name(*c) for c in set(combos)}, shapely.total_bounds(g)


def _hilbert_keys(geoms, present):
    """Hilbert distance of each geometry's bbox midpoint over a fixed BC extent"""
    keys = np.full(len(geoms), NULL_HILBERT, dtype=np.int64)
    if present.any():
        b = shapely.bounds(geoms[present])
        x = np.clip((b[:, 0] + b[:, 2]) / 2, BC_BOUNDS[0], BC_BOUNDS[2])
        y = np.clip((b[:, 1] + b[:, 3]) / 2, BC_BOUNDS[1], BC_BOUNDS[3])
        keys[present] = GeoSeries(shapely.points(x, y)).hilbert_distance(
            total_bounds=BC_BOUNDS, level=HILBERT_LEVEL
        )
    return keys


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


def _check_primary_key(con, path, primary_key, source):
    pk = _quote(primary_key)
    nulls, dupes = con.sql(
        f"SELECT count(*) - count({pk}), count({pk}) - count(DISTINCT {pk}) FROM read_parquet(?)",
        params=[path],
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
    columns=None,
    column_types=None,
    table_definition=None,
):
    """Write a source table to a GeoParquet 2.0 file, returning out_path.

    name: the table's name in the mirror (recorded as "source" in the footer).
    provenance: further footer fields describing the source (eg source_url,
    source_etag). primary_key: checked (not null, unique) and recorded. columns:
    lowercase names of the columns to write (default all), in the source's order.
    column_types: {column: arrow type alias (eg "int32")} to cast columns to.
    table_definition: a BC Data Catalogue record (bcdata.bcdc.get_table_definition),
    to describe the table and its columns in the footer as bcdata does.
    """
    column_types = column_types or {}
    layer = find_table(gdal_path, source_table)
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
    if primary_key and primary_key not in selected:
        raise SourceError(f"{gdal_path} {layer}: no primary key column {primary_key}")
    untyped = [c for c in column_types if c not in selected]
    if untyped:
        raise SourceError(f"{gdal_path} {layer}: column_types for missing columns {untyped}")

    with tempfile.TemporaryDirectory(prefix="bc2parquet_") as tmpdir:
        staging = os.path.join(tmpdir, "staging.parquet")
        n_features, geometry_types, bbox, crs_json = _stage(
            gdal_path, layer, selected, available, spatial, staging
        )
        log.info(f"read {n_features} features from {layer}")
        with duckdb.connect(config={"temp_directory": os.path.join(tmpdir, "duckdb")}) as con:
            if primary_key and n_features:
                _check_primary_key(con, staging, primary_key, f"{gdal_path} {layer}")
            staged = pq.read_schema(staging)
            fields = [
                pa.field(
                    c, arrow_type(column_types[c]) if c in column_types else staged.field(c).type
                )
                for c in selected
            ]
            if spatial:
                geom_type = ga.wkb().with_crs(json.dumps(crs_json))
                fields.append(pa.field(GEOMETRY_COLUMN, geom_type))
            metadata = {}
            if spatial:
                geo = _geo_metadata(crs_json, geometry_types, bbox)
                metadata["geo"] = json.dumps(geo)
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
            hasher = ContentHasher(footer["schema_hash"], fields)
            order = f"{_HILBERT}, {_SEQ}" if spatial else _SEQ
            relation = con.sql(
                f"SELECT {', '.join(_quote(f.name) for f in fields)} FROM read_parquet(?) "
                f"ORDER BY {order}",
                params=[staging],
            )
            reader = (
                relation.to_arrow_reader(ROW_GROUP_SIZE)
                if hasattr(relation, "to_arrow_reader")
                else relation.fetch_arrow_reader(ROW_GROUP_SIZE)
            )
            final = os.path.join(tmpdir, "final.parquet")
            with pq.ParquetWriter(
                final, schema, compression="zstd", compression_level=ZSTD_LEVEL
            ) as writer:
                _write_row_groups(reader, schema, writer, hasher)
                footer["content_hash"] = hasher.hexdigest()
                writer.add_key_value_metadata({FOOTER_KEY: json.dumps(footer)})
        shutil.move(final, out_path)
    return out_path


def _stage(gdal_path, layer, selected, available, spatial, staging):
    """Stream the source table to a staging parquet file (lowercase columns, the
    geometry as WKB, its Hilbert key and the source order), returning (feature
    count, geometry types, bbox, CRS as PROJJSON)"""
    n_features, geometry_types, bbox, crs_json = 0, set(), None, None
    source_names = [available[c] for c in selected]
    with pyogrio.open_arrow(
        gdal_path,
        layer=layer,
        columns=source_names,
        read_geometry=spatial,
        batch_size=BATCH_SIZE,
        use_pyarrow=True,
    ) as (meta, reader):
        if spatial:
            _check_crs(meta["crs"], f"{gdal_path} {layer}")
            crs_json = pyproj.CRS.from_epsg(SRID).to_json_dict()
            geometry_name = meta["geometry_name"] or "wkb_geometry"
        writer = None
        try:
            for batch in reader:
                arrays = [batch.column(available[c]) for c in selected]
                names = list(selected)
                if spatial:
                    wkb = batch.column(geometry_name)
                    if isinstance(wkb.type, pa.ExtensionType):
                        wkb = wkb.storage
                    geoms = shapely.from_wkb(wkb.to_numpy(zero_copy_only=False))
                    present = ~(shapely.is_missing(geoms) | shapely.is_empty(geoms))
                    types, bounds = geometry_summary(geoms, present)
                    geometry_types |= types
                    if bounds is not None:
                        bbox = (
                            bounds
                            if bbox is None
                            else np.concatenate(
                                [np.minimum(bbox[:2], bounds[:2]), np.maximum(bbox[2:], bounds[2:])]
                            )
                        )
                    # the source's WKB, as is (eg measures, which shapely keeps too)
                    arrays += [wkb.cast(pa.binary()), pa.array(_hilbert_keys(geoms, present))]
                    names += [GEOMETRY_COLUMN, _HILBERT]
                arrays.append(pa.array(np.arange(n_features, n_features + batch.num_rows)))
                names.append(_SEQ)
                table = pa.Table.from_arrays(arrays, names=names)
                if writer is None:
                    writer = pq.ParquetWriter(staging, table.schema, compression="lz4")
                writer.write_table(table)
                n_features += batch.num_rows
            if writer is None:  # an empty table: stage its schema
                schema = reader.schema
                fields = [pa.field(c, schema.field(available[c]).type) for c in selected]
                if spatial:
                    fields += [
                        pa.field(GEOMETRY_COLUMN, pa.binary()),
                        pa.field(_HILBERT, pa.int64()),
                    ]
                fields.append(pa.field(_SEQ, pa.int64()))
                writer = pq.ParquetWriter(staging, pa.schema(fields), compression="lz4")
        finally:
            if writer is not None:
                writer.close()
    return n_features, geometry_types, None if bbox is None else bbox.tolist(), crs_json


def _write_row_groups(reader, schema, writer, hasher):
    """Write the sorted rows in full row groups (duckdb doesn't honour the batch size)"""
    geometry = schema.field(GEOMETRY_COLUMN) if GEOMETRY_COLUMN in schema.names else None

    def finalize(batch):
        arrays = []
        for field in schema:
            arr = batch.column(field.name)
            if geometry is not None and field.name == GEOMETRY_COLUMN:
                arr = pa.ExtensionArray.from_storage(field.type, arr)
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
    for batch in reader:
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
