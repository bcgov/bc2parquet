"""Tests for file sources: tables read from a file geodatabase in a zip file
(filesource.py), replicated by replicate.py like WFS tables.

Each test writes a small geodatabase with pyogrio (GDAL's OpenFileGDB driver) and
zips it, as FWA_BC.zip and transport_line.gdb.zip are distributed.
"""

import io
import json
import os
import shutil
import subprocess
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import geopandas as gpd
import obstore
import pandas as pd
import pyarrow.parquet as pq
import pyogrio
import pytest
import requests
import shapely
import stamina
from bcdata.parquet import ContentHasher
from shapely.geometry import Point

import filesource
import replicate

NOW = datetime(2026, 12, 2, 9, 17, tzinfo=UTC)
LAKES = "whse_basemapping.fwa_lakes_poly"
CODES = "whse_basemapping.fwa_edge_type_codes"


def lakes(ids, names):
    # ids as doubles, as FWA stores them; GEOMETRY_Length-like extra columns too
    return gpd.GeoDataFrame(
        {
            "WATERBODY_POLY_ID": [float(i) for i in ids],
            "GNIS_NAME_1": names,
            "AREA_HA": [1.5 * i for i in ids],
            # as BCGW exports have
            "GEOMETRY_AREA": [314.0 for i in ids],
            "GEOMETRY_LEN": [62.8 for i in ids],
            "FEATURE_AREA_SQM": [314.0 for i in ids],
            "FEATURE_LENGTH_M": [62.8 for i in ids],
        },
        geometry=[Point(1000000 + i, 1000000).buffer(10) for i in ids],
        crs="EPSG:3005",
    )


def codes(rows):
    return pd.DataFrame(
        {"EDGE_TYPE": [r[0] for r in rows], "EDGE_DESCRIPTION": [r[1] for r in rows]}
    )


def write_source(folder, tables, password=None, mtime=None):
    """Write tables ({name: DataFrame}) to folder/TEST.gdb, zipped to folder/TEST.zip"""
    folder = Path(folder)
    gdb = folder / "build" / "TEST.gdb"
    shutil.rmtree(folder / "build", ignore_errors=True)
    gdb.parent.mkdir(parents=True)
    for name, df in tables.items():
        options = {}
        if isinstance(df, gpd.GeoDataFrame):
            # Shape_Length / Shape_Area, as Esri's tools add them
            options["layer_options"] = {"CREATE_SHAPE_AREA_AND_LENGTH_FIELDS": "YES"}
        pyogrio.write_dataframe(df, gdb, layer=name, driver="OpenFileGDB", **options)
    zip_path = folder / "TEST.zip"
    zip_path.unlink(missing_ok=True)
    if password:
        subprocess.run(
            ["zip", "-q", "-r", "-P", password, str(zip_path), "TEST.gdb"],
            cwd=gdb.parent,
            check=True,
        )
    else:
        with zipfile.ZipFile(zip_path, "w") as zf:
            for f in sorted(gdb.rglob("*")):
                zf.write(f, f.relative_to(gdb.parent).as_posix())
    if mtime is not None:
        os.utime(zip_path, (mtime, mtime))
    return str(zip_path)


@pytest.fixture
def dest(tmp_path):
    return replicate.Destination("memory://mirror", store=obstore.store.MemoryStore())


def config_for(source, **extra):
    return {
        LAKES: {
            "schedule": "monthly",
            "source": source,
            "primary_key": "waterbody_poly_id",
            "column_types": {"waterbody_poly_id": "int32"},
            **extra,
        },
        CODES: {
            "schedule": "monthly",
            "source": source,
            "primary_key": "edge_type",
        },
    }


def run(dest, config, now=NOW, **kwargs):
    return replicate.run(dest, config, table_metadata={}, now=now, **kwargs)


def mirror_file(dest, table):
    return dest.read_bytes(table, f"{table}.parquet")


def footer(dest, table):
    return json.loads(pq.read_metadata(io.BytesIO(mirror_file(dest, table))).metadata[b"bcdata"])


def changes(dest, table):
    return pq.read_table(io.BytesIO(dest.read_bytes(table, "changes.parquet"))).to_pylist()


def test_initial_load(tmp_path, dest):
    source = write_source(
        tmp_path,
        {
            "FWA_LAKES_POLY": lakes([1, 2, 3], ["a", "b", None]),
            "FWA_EDGE_TYPE_CODES": codes([(1000, "single line"), (1100, "bank")]),
        },
    )
    assert run(dest, config_for(source)) == {}

    data = mirror_file(dest, LAKES)
    meta = pq.read_metadata(io.BytesIO(data))
    schema = pq.read_schema(io.BytesIO(data))
    # lowercase columns, the geometry last and named geometry, without the columns the
    # geodatabase or the BCGW derives from the geometry
    source_fields = pyogrio.read_info(f"/vsizip/{source}/TEST.gdb", layer="FWA_LAKES_POLY")
    derived = {"Shape_Length", "Shape_Area", "GEOMETRY_AREA", "GEOMETRY_LEN"}
    derived |= {"FEATURE_AREA_SQM", "FEATURE_LENGTH_M"}
    assert derived <= set(source_fields["fields"])
    assert schema.names == ["waterbody_poly_id", "gnis_name_1", "area_ha", "geometry"]
    # the source's types, unless given in column_types
    assert str(schema.field("waterbody_poly_id").type) == "int32"
    assert str(schema.field("area_ha").type) == "double"
    # without a catalogue record, GDAL's metadata has only the FID
    assert json.loads(meta.metadata[b"gdal:schema"]) == {"fid": "waterbody_poly_id"}
    assert b"gdal:metadata" not in meta.metadata
    geo = json.loads(meta.metadata[b"geo"])
    # file geodatabases store polygons as multipolygons
    assert geo["columns"]["geometry"]["geometry_types"] == ["MultiPolygon"]
    f = footer(dest, LAKES)
    assert f["source"] == LAKES
    assert f["source_table"] == "FWA_LAKES_POLY"
    assert f["source_url"] == source
    assert f["bcdata_version"] == replicate.bcdata.__version__
    assert "bc2parquet_commit" not in f
    assert f["feature_count"] == 3
    assert f["primary_key"] == "waterbody_poly_id"
    assert f["column_types"] == {"waterbody_poly_id": "int32"}
    assert f["content_hash"].startswith("sha256:")
    df = gpd.read_parquet(io.BytesIO(data))
    assert df.crs.to_epsg() == 3005
    assert sorted(df["waterbody_poly_id"]) == [1, 2, 3]

    # a table without geometry: plain parquet
    codes_meta = pq.read_metadata(io.BytesIO(mirror_file(dest, CODES)))
    assert b"geo" not in codes_meta.metadata
    assert pq.read_table(io.BytesIO(mirror_file(dest, CODES))).to_pylist() == [
        {"edge_type": 1000, "edge_description": "single line"},
        {"edge_type": 1100, "edge_description": "bank"},
    ]

    manifest = replicate.read_manifest(dest)["tables"]
    assert manifest[LAKES]["source_url"] == source
    assert manifest[LAKES]["primary_key"] == "waterbody_poly_id"
    assert manifest[LAKES]["status"] == "initial"
    assert "bbox" not in manifest[CODES]


def test_content_hash_independent_of_download(tmp_path):
    tables = {"FWA_LAKES_POLY": lakes([1, 2], ["a", "b"])}
    a = write_source(tmp_path / "a", tables)
    b = write_source(tmp_path / "b", tables)
    hashes = []
    for i, source in enumerate((a, b)):
        sources = filesource.Sources(str(tmp_path))
        path, _ = sources.open(source)
        out = tmp_path / f"{i}.parquet"
        filesource.to_parquet(
            path,
            "fwa_lakes_poly",
            out,
            name=LAKES,
            provenance={},
            primary_key="waterbody_poly_id",
        )
        hashes.append(json.loads(pq.read_metadata(out).metadata[b"bcdata"])["content_hash"])
        sources.close()
    assert hashes[0] == hashes[1]


def write_table(tmp_path, gdf, layer="FWA_LAKES_POLY", **options):
    """Write one source table to a parquet file with filesource.to_parquet (keyed on
    waterbody_poly_id unless hash_columns are given)"""
    if "hash_columns" not in options:
        options.setdefault("primary_key", "waterbody_poly_id")
    sources = filesource.Sources(str(tmp_path))
    path, _ = sources.open(write_source(tmp_path / "source", {layer: gdf}))
    out = tmp_path / "out.parquet"
    try:
        filesource.to_parquet(path, layer, out, name=LAKES, provenance={}, **options)
    finally:
        sources.close()
    return out


def test_row_order(tmp_path):
    # rows in the order bcdata.parquet writes them: by the Hilbert key of each
    # geometry's bbox midpoint over BC's extent (equal keys by the primary key, not
    # the source's order), missing geometries last
    xy = [
        (1500000, 1500000),
        (1000000, 1000000),
        (None, None),
        (1500000, 1500000),
        (400000, 1700000),
    ]
    gdf = lakes([4, 2, 3, 1, 5], list("abcde"))
    gdf = gdf.set_geometry(
        gpd.GeoSeries([None if x is None else Point(x, y).buffer(10) for x, y in xy], crs=3005)
    )
    out = write_table(tmp_path, gdf)

    present = gdf[gdf.geometry.notna()]
    keys = present.geometry.centroid.hilbert_distance(total_bounds=filesource.BC_BOUNDS, level=16)
    expected = list(
        present.assign(key=keys).sort_values(["key", "WATERBODY_POLY_ID"])["WATERBODY_POLY_ID"]
    )
    assert expected.index(1.0) < expected.index(4.0)  # same point, reversed in the source
    expected.append(3.0)
    assert pq.read_table(out)["waterbody_poly_id"].to_pylist() == expected

    # the native Parquet GEOMETRY type, with GeoParquet metadata
    meta = pq.read_metadata(out)
    assert "Geometry" in str(meta.schema.column(meta.schema.names.index("geometry")).logical_type)
    geo = json.loads(meta.metadata[b"geo"])["columns"]["geometry"]
    assert geo["bbox"] == [399990.0, 999990.0, 1500010.0, 1700010.0]
    assert geo["crs"]["id"] == {"authority": "EPSG", "code": 3005}

    # the footer's content hash is the hash of the file's rows
    table = pq.read_table(out)
    f = json.loads(meta.metadata[b"bcdata"])
    hasher = ContentHasher(f["schema_hash"], list(table.schema))
    hasher.update(table)
    assert hasher.hexdigest() == f["content_hash"]


def written(out):
    """(rows, content hash) of a file written by filesource.to_parquet"""
    meta = pq.read_metadata(out)
    rows = pq.read_table(out).drop_columns("geometry").to_pylist()
    return rows, json.loads(meta.metadata[b"bcdata"])["content_hash"]


def test_order_independent_of_source(tmp_path):
    # the same rows in another order in the source: the same file
    gdf = lakes([1, 2, 3], ["a", "b", "c"])
    gdf = gdf.set_geometry(gpd.GeoSeries([Point(1000000, 1000000).buffer(10)] * 3, crs=3005))
    a = written(write_table(tmp_path / "a", gdf))
    b = written(write_table(tmp_path / "b", gdf.iloc[::-1]))
    assert a == b
    assert [r["waterbody_poly_id"] for r in a[0]] == [1, 2, 3]


def test_order_hash_columns_with_duplicates(tmp_path):
    # rows sharing hash_columns values: ordered by their other columns
    gdf = lakes([1, 2, 3, 4], ["b", "a", "b", "a"])
    gdf["WATERBODY_POLY_ID"] = 1.0
    gdf["AREA_HA"] = [2.0, 1.0, 1.0, 2.0]
    gdf = gdf.set_geometry(gpd.GeoSeries([Point(1000000, 1000000).buffer(10)] * 4, crs=3005))
    options = {"hash_columns": ["waterbody_poly_id"], "allow_duplicates": True}
    a = written(write_table(tmp_path / "a", gdf, **options))
    b = written(write_table(tmp_path / "b", gdf.iloc[::-1], **options))
    assert a == b
    assert [(r["gnis_name_1"], r["area_ha"]) for r in a[0]] == [
        ("a", 1.0),
        ("a", 2.0),
        ("b", 1.0),
        ("b", 2.0),
    ]


def test_no_fid_needed(tmp_path):
    # a source without an FID column (FlatGeobuf) is ordered by its key
    gdf = gpd.GeoDataFrame(
        {"ID": [2, 1]}, geometry=[Point(1000000, 1000000).buffer(10)] * 2, crs=3005
    )
    fgb = tmp_path / "lakes.fgb"
    gdf.to_file(fgb, driver="FlatGeobuf")
    assert not pyogrio.read_info(fgb)["fid_column"]
    out = tmp_path / "out.parquet"
    filesource.to_parquet(str(fgb), "lakes", out, name=LAKES, provenance={}, primary_key="id")
    assert pq.read_table(out)["id"].to_pylist() == [1, 2]


def test_key_needed(tmp_path):
    with pytest.raises(filesource.SourceError, match="give primary_key or hash_columns"):
        write_table(tmp_path, lakes([1], ["a"]), primary_key=None)


@pytest.mark.parametrize(
    "names, dataset",
    [
        (["FWA_BC.gdb/", "FWA_BC.gdb/a0000001.gdbtable", "FWA_BC.gdb/gdb"], "FWA_BC.gdb"),
        (["x/TEST.gpkg", "readme.txt"], "x/TEST.gpkg"),
        (["TEST.fgb", "__MACOSX/._TEST.fgb"], "TEST.fgb"),
        (["roads.GeoJSON"], "roads.GeoJSON"),
    ],
)
def test_dataset_name(names, dataset):
    assert filesource._dataset_name(names, "x.zip") == dataset


@pytest.mark.parametrize(
    "names",
    [
        ["readme.txt"],
        ["a.gdb/gdb", "b.gpkg"],
        ["a.shp", "a.shx", "a.dbf"],
        ["a.gpkg", "b.gpkg"],
    ],
)
def test_dataset_name_not_one(names):
    with pytest.raises(filesource.SourceError, match="expected one"):
        filesource._dataset_name(names, "x.zip")


def points(ids):
    return gpd.GeoDataFrame(
        {"ID": ids, "NAME": [f"n{i}" for i in ids]},
        geometry=[Point(1000000 + i, 1000000) for i in ids],
        crs=3005,
    )


# (driver, path of the dataset in the zip, whether it holds several tables)
FORMATS = {
    "gpkg": ("GPKG", "data/TEST.gpkg", True),
    "fgb": ("FlatGeobuf", "TEST.fgb", False),
    "geojson": ("GeoJSON", "TEST.geojson", False),
}


def write_format(folder, fmt, tables):
    """Write tables ({name: GeoDataFrame}) in a format of FORMATS, zipped to
    folder/TEST.zip"""
    driver, dataset, _ = FORMATS[fmt]
    path = Path(folder) / "build" / dataset
    path.parent.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_file(path, driver=driver, layer=name)
    zip_path = Path(folder) / "TEST.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.write(path, dataset)
    return str(zip_path)


@pytest.mark.parametrize("fmt", FORMATS)
def test_formats(tmp_path, fmt):
    # single-table formats hold one table, named after the file
    names = ["LAKES", "STREAMS"] if FORMATS[fmt][2] else ["TEST"]
    source = write_format(tmp_path, fmt, {n: points([2, 1, 3]) for n in names})
    assert sorted(filesource.list_tables(filesource.remote_gdal_path(source))) == names
    sources = filesource.Sources(str(tmp_path))
    path, _ = sources.open(source)
    try:
        for name in names:
            out = tmp_path / f"{name}.parquet"
            filesource.to_parquet(
                path, name.lower(), out, name=name, provenance={}, primary_key="id"
            )
            table = pq.read_table(out)
            assert table.column_names == ["id", "name", "geometry"]
            assert table["id"].to_pylist() == [1, 2, 3]
    finally:
        sources.close()


def test_cast_rounding_fails(tmp_path):
    # casts are checked: a value the type can't hold fails the table
    gdf = lakes([1, 2], ["a", "b"])
    gdf["AREA_HA"] = [1.0, 2.5]
    with pytest.raises(filesource.SourceCheckError, match="area_ha: can't be written as int32"):
        write_table(tmp_path, gdf, column_types={"area_ha": "int32"})
    gdf["AREA_HA"] = [1.0, 3e10]  # too big
    with pytest.raises(filesource.SourceCheckError, match="area_ha: can't be written as int32"):
        write_table(tmp_path, gdf, column_types={"area_ha": "int32"})
    gdf["AREA_HA"] = [1.0, 3e10]
    out = write_table(tmp_path, gdf, column_types={"area_ha": "int64"})
    assert pq.read_table(out)["area_ha"].to_pylist() == [1, 30000000000]


@pytest.mark.skipif(shutil.which("ogr2ogr") is None, reason="needs ogr2ogr")
def test_measures_kept(tmp_path):
    # pyogrio can't write measured geometries: write the geodatabase with ogr2ogr
    csv = tmp_path / "routes.csv"
    csv.write_text(
        'BLUE_LINE_KEY,WKT\n1,"LINESTRING ZM (1200000 500000 10 0,1200100 500100 20 141.4)"\n'
    )
    gdb = tmp_path / "TEST.gdb"
    subprocess.run(
        [
            "ogr2ogr",
            "-f",
            "OpenFileGDB",
            str(gdb),
            str(csv),
            "-nln",
            "FWA_ROUTES_SP",
            "-a_srs",
            "EPSG:3005",
            "-nlt",
            "LINESTRINGZM",
            "-oo",
            "GEOM_POSSIBLE_NAMES=WKT",
            "-oo",
            "KEEP_GEOM_COLUMNS=NO",
        ],
        check=True,
    )
    out = tmp_path / "out.parquet"
    filesource.to_parquet(
        str(gdb), "FWA_ROUTES_SP", out, name="routes", provenance={}, primary_key="blue_line_key"
    )
    geo = json.loads(pq.read_metadata(out).metadata[b"geo"])["columns"]["geometry"]
    assert geo["geometry_types"] == ["MultiLineString ZM"]
    geom = shapely.from_wkb(pq.read_table(out)["geometry"][0].as_py())
    coords = shapely.get_coordinates(geom, include_z=True, include_m=True).ravel().tolist()
    # the geodatabase stores measures to its precision
    assert coords == pytest.approx([1200000, 500000, 10, 0, 1200100, 500100, 20, 141.4])


def test_unchanged_source_not_downloaded(tmp_path, dest, monkeypatch):
    source = write_source(
        tmp_path,
        {"FWA_LAKES_POLY": lakes([1], ["a"]), "FWA_EDGE_TYPE_CODES": codes([(1, "x")])},
        mtime=1_700_000_000,
    )
    config = config_for(source)
    run(dest, config)

    def fail(*args, **kwargs):
        raise AssertionError("downloaded")

    monkeypatch.setattr(filesource.Sources, "open", fail)
    later = NOW + timedelta(days=30)
    assert run(dest, config, now=later) == {}
    entry = replicate.read_manifest(dest)["tables"][LAKES]
    assert (entry["status"], entry["checked"]) == ("unchanged", later.isoformat())
    # the options it was written with changed: downloaded again
    config[LAKES]["columns"] = ["waterbody_poly_id", "gnis_name_1"]
    assert "downloaded" in run(dest, config, now=later + timedelta(days=31))[LAKES]


def test_changed_source(tmp_path, dest):
    source = write_source(
        tmp_path,
        {
            "FWA_LAKES_POLY": lakes([1, 2, 3], ["a", "b", "c"]),
            "FWA_EDGE_TYPE_CODES": codes([(1, "x"), (2, "y")]),
        },
        mtime=1_700_000_000,
    )
    config = config_for(source)
    run(dest, config)
    write_source(
        tmp_path,
        {
            "FWA_LAKES_POLY": lakes([1, 2, 4], ["a", "B", "d"]),
            "FWA_EDGE_TYPE_CODES": codes([(1, "x"), (2, "Y")]),
        },
        mtime=1_800_000_000,
    )
    later = NOW + timedelta(days=30)
    assert run(dest, config, now=later) == {}
    row = changes(dest, LAKES)[-1]
    assert row["kind"] == "changed"
    assert (row["inserted_keys"], row["deleted_keys"], row["updated_keys"]) == ([4], [3], [2])
    row = changes(dest, CODES)[-1]
    assert row["updated_keys"] == [2]


def test_columns_selected(tmp_path, dest):
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])})
    config = {LAKES: config_for(source, columns=["waterbody_poly_id", "area_ha"])[LAKES]}
    assert run(dest, config) == {}
    schema = pq.read_schema(io.BytesIO(mirror_file(dest, LAKES)))
    assert schema.names == ["waterbody_poly_id", "area_ha", "geometry"]
    assert footer(dest, LAKES)["columns_selected"] == ["waterbody_poly_id", "area_ha"]


def test_exclude_columns(tmp_path, dest):
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])})
    # a column the source no longer has is skipped
    config = {LAKES: config_for(source, exclude_columns=["area_ha", "gone"])[LAKES]}
    assert run(dest, config) == {}
    names = pq.read_schema(io.BytesIO(mirror_file(dest, LAKES))).names
    assert "area_ha" not in names
    assert footer(dest, LAKES)["columns_selected"] == names[:-1]  # all but the geometry


def test_exclude_columns_with_columns():
    text = (
        '["a.b"]\nschedule = "weekly"\nsource = "/x.zip"\nprimary_key = "id"\n'
        'columns = ["id", "name"]\nexclude_columns = ["name"]'
    )
    with pytest.raises(replicate.ConfigError, match="not both"):
        replicate.load_config(text, table_metadata={})


def test_source_table_name(tmp_path, dest):
    source = write_source(tmp_path, {"TRANSPORT_LINE": lakes([1], ["a"])})
    config = {
        "transport_line": {
            "schedule": "weekly",
            "source": source,
            "primary_key": "waterbody_poly_id",
        },
        "roads": {
            "schedule": "weekly",
            "source": source,
            "source_table": "transport_line",
            "primary_key": "waterbody_poly_id",
        },
    }
    assert run(dest, config) == {}
    assert footer(dest, "transport_line")["source_table"] == "TRANSPORT_LINE"
    assert footer(dest, "roads")["source_table"] == "TRANSPORT_LINE"


def test_duplicate_primary_key(tmp_path, dest):
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1, 1], ["a", "b"])})
    failures = run(dest, {LAKES: config_for(source)[LAKES]})
    assert "duplicated values in waterbody_poly_id" in failures[LAKES]


@pytest.mark.skipif(shutil.which("zip") is None, reason="needs the zip command")
def test_password(tmp_path, dest, monkeypatch):
    source = write_source(tmp_path, {"TRANSPORT_LINE": lakes([1], ["a"])}, password="secret")
    config = {
        "transport_line": {
            "schedule": "weekly",
            "source": source,
            "source_password": "TEST_ZIP_PASSWORD",
            "primary_key": "waterbody_poly_id",
        },
    }
    monkeypatch.delenv("TEST_ZIP_PASSWORD", raising=False)
    assert "set $TEST_ZIP_PASSWORD" in run(dest, config)["transport_line"]
    monkeypatch.setenv("TEST_ZIP_PASSWORD", "wrong")
    assert "wrong password" in run(dest, config)["transport_line"]
    monkeypatch.setenv("TEST_ZIP_PASSWORD", "secret")
    assert run(dest, config) == {}
    assert footer(dest, "transport_line")["feature_count"] == 1
    # an encrypted zip can still be listed (--validate checks its source exists)
    assert filesource.remote_gdal_path(source) == f"/vsizip/{source}/TEST.gdb"


@pytest.mark.skipif(shutil.which("zip") is None, reason="needs the zip command")
def test_password_download_removed(tmp_path, monkeypatch):
    # a downloaded encrypted zip is deleted once extracted; a local one is kept
    local = write_source(tmp_path, {"TRANSPORT_LINE": lakes([1], ["a"])}, password="secret")
    monkeypatch.setenv("TEST_ZIP_PASSWORD", "secret")
    monkeypatch.setattr(filesource, "source_info", lambda source: {"etag": "x"})
    monkeypatch.setattr(filesource, "_download", lambda url, path: shutil.copyfile(local, path))
    sources = filesource.Sources(str(tmp_path / "work"))
    (tmp_path / "work").mkdir()
    try:
        path, _ = sources.open("https://example.com/TEST.zip", "TEST_ZIP_PASSWORD")
        folder = sources.current[-1]
        assert not os.path.exists(os.path.join(folder, "TEST.zip"))
        assert filesource.list_tables(path) == ["TRANSPORT_LINE"]
        sources.open(local, "TEST_ZIP_PASSWORD")
        assert os.path.exists(local)
    finally:
        sources.close()


def test_sources_downloaded_once(tmp_path, dest, monkeypatch):
    a = write_source(
        tmp_path / "a",
        {"FWA_LAKES_POLY": lakes([1], ["a"]), "FWA_EDGE_TYPE_CODES": codes([(1, "x")])},
    )
    b = write_source(tmp_path / "b", {"TRANSPORT_LINE": lakes([1], ["a"])})
    config = {
        **config_for(a),
        "transport_line": {"schedule": "weekly", "source": b, "primary_key": "waterbody_poly_id"},
    }
    opened = []
    real = filesource.source_info

    def counting(source):
        opened.append(source)
        return real(source)

    monkeypatch.setattr(filesource, "source_info", counting)
    assert run(dest, config) == {}
    assert opened == [a, b]


# ---- configuration ----


@pytest.mark.parametrize(
    "fields, message",
    [
        ({"primary_key": "id"}, "apply only to file sources"),
        ({"source": "relative.zip", "primary_key": "id"}, "source must be a URL"),
        ({"source": "/data/x.zip"}, "no primary_key here"),
        ({"source": "/data/x.zip", "primary_key": "ID"}, "primary_key must be lowercase"),
        (
            {"source": "/data/x.zip", "primary_key": "id", "hash_columns": ["a"]},
            "remove hash_columns",
        ),
        (
            {"source": "/data/x.zip", "primary_key": "id", "columns": ["name"]},
            "columns must include ['id']",
        ),
        (
            {"source": "/data/x.zip", "primary_key": "id", "columns": ["id", "geometry"]},
            "not the geometry",
        ),
    ],
)
def test_source_config_errors(fields, message):
    text = '["test.t"]\nschedule = "weekly"\n' + "".join(
        f"{k} = {json.dumps(v)}\n" for k, v in fields.items()
    )
    with pytest.raises(replicate.ConfigError, match=message.replace("[", r"\[")):
        replicate.load_config(text, table_metadata={})


def test_shared_source_schedule():
    text = (
        '["a"]\nschedule = "weekly"\nsource = "/x.zip"\nprimary_key = "id"\n'
        '["b"]\nschedule = "monthly"\nsource = "/x.zip"\nprimary_key = "id"\n'
    )
    with pytest.raises(replicate.ConfigError, match="must share a schedule"):
        replicate.load_config(text, table_metadata={})


def test_shared_source_day():
    text = (
        '["a"]\nschedule = "weekly"\nday = "friday"\nsource = "/x.zip"\nprimary_key = "id"\n'
        '["b"]\nschedule = "weekly"\nsource = "/x.zip"\nprimary_key = "id"\n'
    )
    with pytest.raises(replicate.ConfigError, match="must share a schedule"):
        replicate.load_config(text, table_metadata={})
    text = text.replace('weekly"\nsource', 'weekly"\nday = "friday"\nsource')
    assert replicate.load_config(text, table_metadata={})["b"]["day"] == "friday"
    # the default day: the same as giving it
    text = text.replace('day = "friday"', 'day = "monday"', 1).replace('\nday = "friday"', "")
    replicate.load_config(text, table_metadata={})


def test_find_source_problems(tmp_path):
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])})
    config = {
        LAKES: {
            "schedule": "monthly",
            "source": source,
            "primary_key": "waterbody_poly_id",
            "hash_columns": None,
            "exclude_columns": ["nope"],
        },
        "x.missing": {"schedule": "monthly", "source": source, "primary_key": "id"},
        "y.gone": {
            "schedule": "monthly",
            "source": str(tmp_path / "gone.zip"),
            "primary_key": "id",
        },
    }
    config[LAKES].pop("hash_columns")
    problems = replicate.find_source_problems(config)
    assert (LAKES, f"column `nope` not found in {source}") in problems
    assert any(t == "x.missing" and "table not found" in p for t, p in problems)
    assert any(t == "y.gone" and "can't be read" in p for t, p in problems)
    assert len(problems) == 3


def test_column_types_checked(tmp_path, dest):
    lakes_ = lakes([1, 2], ["a", "b"])
    lakes_["AREA_HA"] = [1.0, 2.5]
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes_})
    config = {LAKES: config_for(source, column_types={"area_ha": "int64"})[LAKES]}
    failures = run(dest, config)
    assert "area_ha: can't be written as int64" in failures[LAKES]
    config[LAKES]["column_types"] = {"waterbody_poly_id": "int64", "gnis_name_1": "large_string"}
    assert run(dest, config) == {}
    schema = pq.read_schema(io.BytesIO(mirror_file(dest, LAKES)))
    assert str(schema.field("gnis_name_1").type) == "large_string"
    # changing column_types rewrites the file, although the source is unchanged
    config[LAKES]["column_types"] = {"waterbody_poly_id": "int32"}
    assert run(dest, config, now=NOW + timedelta(days=31)) == {}
    assert footer(dest, LAKES)["column_types"] == {"waterbody_poly_id": "int32"}


@pytest.mark.parametrize(
    "column_types, message",
    [
        ({"id": "integer"}, "unknown type 'integer'"),
        ({"ID": "int32"}, "must be a lowercase attribute"),
        ({"geometry": "binary"}, "must be a lowercase attribute"),
        ({"other": "int32"}, "other is not in columns"),
    ],
)
def test_column_types_config(column_types, message):
    text = (
        '["t"]\nschedule = "weekly"\nsource = "/x.zip"\nprimary_key = "id"\n'
        'columns = ["id"]\n[t.column_types]\n'
        + "".join(f'{k} = "{v}"\n' for k, v in column_types.items())
    )
    with pytest.raises(replicate.ConfigError, match=message):
        replicate.load_config(text, table_metadata={})


# ---------------------------------------------------------------------------
# partitioned tables
# ---------------------------------------------------------------------------

STREAMS = "whse_basemapping.fwa_stream_networks_sp"


def partitioned_config(source, **extra):
    return {
        STREAMS: {
            "schedule": "monthly",
            "source": source,
            "partition_tables": "[A-Z]{4}",
            "primary_key": "waterbody_poly_id",
            "column_types": {"waterbody_poly_id": "int32"},
            **extra,
        }
    }


def partition_footer(dest, name):
    data = dest.read_bytes(STREAMS, STREAMS, f"{name}.parquet")
    return json.loads(pq.read_metadata(io.BytesIO(data)).metadata[b"bcdata"])


def manifest_entry(dest):
    return replicate.read_manifest(dest)["tables"][STREAMS]


def test_partitioned_initial_load(tmp_path, dest):
    source = write_source(
        tmp_path,
        {
            "AAAA": lakes([1, 2], ["a", "b"]),
            "BBBB": lakes([3], ["c"]),
            "_max_linear_feature_id": codes([(1, "x")]),  # not a partition
        },
    )
    assert run(dest, partitioned_config(source)) == {}
    names = sorted(m["path"].rsplit("/", 1)[-1] for m in dest.list(STREAMS, STREAMS))
    assert names == ["AAAA.parquet", "BBBB.parquet"]
    meta = partition_footer(dest, "AAAA")
    assert (meta["partition"], meta["feature_count"], meta["source_table"]) == ("AAAA", 2, "AAAA")
    entry = manifest_entry(dest)
    assert entry["path"] == f"{STREAMS}/{STREAMS}/"
    assert "etag" not in entry  # a folder: each partition has its own
    assert entry["feature_count"] == 3
    assert entry["status"] == "initial"
    assert sorted(entry["partitions"]) == ["AAAA", "BBBB"]
    part = entry["partitions"]["AAAA"]
    assert part["path"] == f"{STREAMS}/{STREAMS}/AAAA.parquet"
    assert {"size", "etag", "bbox", "content_hash", "feature_count"} <= set(part)
    assert entry["content_hash"] == replicate.partitioned_content_hash(entry["partitions"])
    [row] = changes(dest, STREAMS)
    assert (row["kind"], row["current_feature_count"]) == ("initial", 3)


def test_partitioned_unchanged(tmp_path, dest, monkeypatch):
    source = write_source(
        tmp_path, {"AAAA": lakes([1], ["a"]), "BBBB": lakes([2], ["b"])}, mtime=1_700_000_000
    )
    config = partitioned_config(source)
    run(dest, config)
    before = manifest_entry(dest)
    assert before["source_checked"]["options"]["partition_tables"] == "[A-Z]{4}"

    monkeypatch.setattr(filesource.Sources, "open", lambda *a: pytest.fail("downloaded"))
    later = NOW + timedelta(days=30)
    assert run(dest, config, now=later) == {}
    entry = manifest_entry(dest)
    assert (entry["status"], entry["checked"]) == ("unchanged", later.isoformat())
    assert entry["partitions"] == before["partitions"]
    monkeypatch.undo()

    # an option changed: downloaded and compared (nothing to upload), then recorded
    config[STREAMS]["columns"] = ["waterbody_poly_id", "gnis_name_1", "area_ha"]
    assert run(dest, config, now=later + timedelta(days=31)) == {}
    entry = manifest_entry(dest)
    assert entry["status"] == "unchanged"
    assert entry["source_checked"]["options"]["columns"] == config[STREAMS]["columns"]
    assert len(changes(dest, STREAMS)) == 1


def test_partitioned_changes(tmp_path, dest):
    source = write_source(
        tmp_path,
        {
            "AAAA": lakes([1, 2, 3], ["a", "b", "c"]),
            "BBBB": lakes([4], ["d"]),
            "DDDD": lakes([5], ["e"]),
        },
        mtime=1_700_000_000,
    )
    config = partitioned_config(source)
    run(dest, config)
    etag_b = manifest_entry(dest)["partitions"]["BBBB"]["etag"]
    # AAAA: 2 updated, 3 moves to CCCC (new: deleted and inserted), 6 inserted;
    # DDDD removed (5 deleted)
    write_source(
        tmp_path,
        {
            "AAAA": lakes([1, 2, 6], ["a", "B", "f"]),
            "BBBB": lakes([4], ["d"]),
            "CCCC": lakes([3], ["c"]),
        },
        mtime=1_800_000_000,
    )
    later = NOW + timedelta(days=30)
    assert run(dest, config, now=later) == {}
    row = changes(dest, STREAMS)[-1]
    assert row["kind"] == "changed"
    assert (row["inserted_keys"], row["deleted_keys"], row["updated_keys"]) == (
        [3, 6],
        [3, 5],
        [2],
    )
    assert (row["inserted"], row["deleted"], row["updated"]) == (2, 2, 1)

    # tile counts are summed across partitions (the lakes are all in one tile)
    # the tile from (999587.5, 993787.5): 8200 rows and 8400 columns of 100 m cells
    assert row["changed_tiles"] == [
        {"tile": 8200 * 100_000 + 8400, "inserted": 2, "deleted": 2, "updated": 1}
    ]
    # 1 in AAAA, and BBBB's (not diffed)
    assert row["unchanged"] == 2
    assert row["partitions_added"] == ["CCCC"]
    assert row["partitions_removed"] == ["DDDD"]
    assert row["partitions_changed"] == ["AAAA"]
    assert (row["previous_feature_count"], row["current_feature_count"]) == (5, 5)

    entry = manifest_entry(dest)
    assert sorted(entry["partitions"]) == ["AAAA", "BBBB", "CCCC"]
    assert entry["partitions"]["BBBB"]["etag"] == etag_b  # not uploaded again
    assert not dest.exists(STREAMS, STREAMS, "DDDD.parquet")
    assert entry["content_hash"] == row["current_content_hash"]


def test_partitioned_duplicate_key_across_partitions(tmp_path, dest):
    source = write_source(tmp_path, {"AAAA": lakes([1], ["a"]), "BBBB": lakes([1], ["b"])})
    failures = run(dest, partitioned_config(source))
    assert "DuplicateKeyError" in failures[STREAMS]
    assert not dest.list(STREAMS, STREAMS)


def test_partitioned_no_partitions(tmp_path, dest):
    source = write_source(tmp_path, {"_other": lakes([1], ["a"])})
    assert "no tables in" in run(dest, partitioned_config(source))[STREAMS]


def _fail_partition_upload(monkeypatch, name):
    original = replicate.Destination.upload

    def upload(self, local_path, *parts):
        if parts[-1] == f"{name}.parquet":
            raise OSError("upload failed")
        return original(self, local_path, *parts)

    monkeypatch.setattr(replicate.Destination, "upload", upload)


def test_partitioned_failed_upload_completed(tmp_path, dest, monkeypatch):
    source = write_source(
        tmp_path, {"AAAA": lakes([1], ["a"]), "BBBB": lakes([2], ["b"])}, mtime=1_700_000_000
    )
    config = partitioned_config(source)
    run(dest, config)
    write_source(
        tmp_path, {"AAAA": lakes([1], ["A"]), "BBBB": lakes([2], ["B"])}, mtime=1_800_000_000
    )
    _fail_partition_upload(monkeypatch, "BBBB")
    later = NOW + timedelta(days=30)
    assert "upload failed" in run(dest, config, now=later)[STREAMS]
    assert len(changes(dest, STREAMS)) == 2
    monkeypatch.undo()
    # the source is as logged: the rest uploaded, no further row
    assert run(dest, config, now=later + timedelta(days=1)) == {}
    log_rows = changes(dest, STREAMS)
    assert len(log_rows) == 2
    assert log_rows[-1]["updated_keys"] == [1, 2]
    entry = manifest_entry(dest)
    assert entry["content_hash"] == log_rows[-1]["current_content_hash"]
    assert (
        partition_footer(dest, "BBBB")["content_hash"]
        == (entry["partitions"]["BBBB"]["content_hash"])
    )
    # and the next check finds it current
    assert run(dest, config, now=later + timedelta(days=40)) == {}
    assert len(changes(dest, STREAMS)) == 2


def test_partitioned_failed_upload_source_changed(tmp_path, dest, monkeypatch):
    source = write_source(
        tmp_path, {"AAAA": lakes([1], ["a"]), "BBBB": lakes([2], ["b"])}, mtime=1_700_000_000
    )
    config = partitioned_config(source)
    run(dest, config)
    write_source(
        tmp_path, {"AAAA": lakes([1], ["A"]), "BBBB": lakes([2], ["B"])}, mtime=1_800_000_000
    )
    _fail_partition_upload(monkeypatch, "BBBB")
    later = NOW + timedelta(days=30)
    run(dest, config, now=later)
    monkeypatch.undo()
    write_source(
        tmp_path, {"AAAA": lakes([1], ["A"]), "BBBB": lakes([2], ["C"])}, mtime=1_900_000_000
    )
    # left for a person to sort out: the table fails until then
    failures = run(dest, config, now=later + timedelta(days=1))
    assert "PartialUploadError" in failures[STREAMS]
    assert "['BBBB']" in failures[STREAMS]
    assert len(changes(dest, STREAMS)) == 2


@pytest.mark.parametrize(
    "fields, message",
    [
        ({"partition_tables": "[A-Z"}, "partition_tables: "),
        ({"partition_tables": ""}, "must be a regular expression"),
        ({"partition_tables": "X", "source_table": "Y"}, "not both"),
    ],
)
def test_partition_config_errors(fields, message):
    text = '["t"]\nschedule = "weekly"\nsource = "/x.zip"\nprimary_key = "id"\n' + "".join(
        f"{k} = {json.dumps(v)}\n" for k, v in fields.items()
    )
    with pytest.raises(replicate.ConfigError, match=message):
        replicate.load_config(text, table_metadata={})


def test_find_source_problems_unchanged(tmp_path, dest, monkeypatch):
    """With the manifest, only tables whose source or options changed since
    replication last read them are read"""
    source = write_source(
        tmp_path,
        {
            "FWA_LAKES_POLY": lakes([1], ["a"]),
            "FWA_EDGE_TYPE_CODES": codes([(1000, "single line")]),
        },
    )
    config = config_for(source)
    assert run(dest, config) == {}
    manifest = replicate.read_manifest(dest)
    read = []
    original = filesource.table_columns

    def table_columns(path, name):
        read.append(name)
        return original(path, name)

    monkeypatch.setattr(filesource, "table_columns", table_columns)

    # unchanged: not read
    assert replicate.find_source_problems(config, manifest) == []
    assert read == []
    # changed options: that table is read, and its problems found
    config[LAKES]["columns"] = ["nope"]
    problems = replicate.find_source_problems(config, manifest)
    assert problems == [(LAKES, f"column `nope` not found in {source}")]
    assert [n.upper() for n in read] == ["FWA_LAKES_POLY"]
    config[LAKES].pop("columns")
    # changed exclude_columns: that table is read
    read.clear()
    config[CODES]["exclude_columns"] = ["nope"]
    problems = replicate.find_source_problems(config, manifest)
    assert problems == [(CODES, f"column `nope` not found in {source}")]
    assert [n.upper() for n in read] == ["FWA_EDGE_TYPE_CODES"]
    config[CODES].pop("exclude_columns")
    # a table not replicated yet: read
    read.clear()
    del manifest["tables"][LAKES]
    assert replicate.find_source_problems(config, manifest) == []
    assert [n.upper() for n in read] == ["FWA_LAKES_POLY"]
    # a changed source: every table read
    read.clear()
    manifest = replicate.read_manifest(dest)
    write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1, 2], ["a", "b"])}, mtime=1)
    problems = replicate.find_source_problems(config, manifest)
    assert sorted(n.upper() for n in read) == ["FWA_EDGE_TYPE_CODES", "FWA_LAKES_POLY"]
    assert [t for t, _ in problems] == [CODES]
    # a source that's gone: a problem with each table
    os.remove(source)
    problems = replicate.find_source_problems(config, manifest)
    assert sorted(t for t, p in problems if "can't be read" in p) == [CODES, LAKES]


def test_fetch_manifest(tmp_path, dest):
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])})
    assert run(dest, {LAKES: config_for(source)[LAKES]}) == {}
    path = tmp_path / "manifest.json"
    path.write_bytes(dest.read_bytes(replicate.MANIFEST))
    assert replicate.fetch_manifest(str(path)) == replicate.read_manifest(dest)
    path.write_text(json.dumps({"manifest_version": 99, "tables": {}}))
    with pytest.raises(ValueError, match="manifest_version 99"):
        replicate.fetch_manifest(str(path))


def test_find_source_problems_partitioned(tmp_path):
    source = write_source(tmp_path, {"AAAA": lakes([1], ["a"])})
    config = partitioned_config(source, exclude_columns=["nope"])
    config["x.none"] = {**config[STREAMS], "partition_tables": "[0-9]+"}
    config["x.none"].pop("exclude_columns")
    problems = replicate.find_source_problems(config)
    assert problems == [
        (STREAMS, f"column `nope` not found in {source}"),
        ("x.none", f"no tables in {source} match `[0-9]+`"),
    ]


def test_partitioned_columns_differ(tmp_path, dest):
    odd = lakes([2], ["b"])
    odd["EXTRA"] = ["x"]
    source = write_source(
        tmp_path, {"AAAA": lakes([1], ["a"]), "BBBB": odd, "CCCC": lakes([3], ["c"])}
    )
    failures = run(dest, partitioned_config(source))
    assert "BBBB: extra ['extra']" in failures[STREAMS]
    columns = ["waterbody_poly_id", "gnis_name_1", "area_ha"]
    assert run(dest, partitioned_config(source, columns=columns)) == {}


# ---------------------------------------------------------------------------
# catalogue records
# ---------------------------------------------------------------------------

DEFINITION = {
    "description": "Lakes of BC",
    "comments": "lakes comments",
    "schema": [
        {"column_name": "WATERBODY_POLY_ID", "column_comments": "the lake's id"},
        {"column_name": "NOT_IN_FILE", "column_comments": "x"},
    ],
    "catalogue": {
        "title": "Freshwater Atlas - Lakes",
        "url": "https://catalogue.data.gov.bc.ca/dataset/lakes",
        "license": {"title": "Open Government Licence", "url": "https://example"},
        "publisher": "GeoBC",
    },
}


@pytest.fixture
def lookups(monkeypatch):
    """Catalogue lookups made, answered with DEFINITION"""
    names = []

    def lookup(name):
        names.append(name)
        return DEFINITION

    monkeypatch.setattr(replicate.bcdata.bcdc, "get_table_definition", lookup)
    return names


def test_catalogue(tmp_path, dest, lookups):
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])}, mtime=1_700_000_000)
    config = {LAKES: config_for(source)[LAKES]}
    run(dest, config)
    assert footer(dest, LAKES)["catalogue"] is None
    # added: the file is rewritten with the record, a metadata change
    config[LAKES]["catalogue"] = LAKES
    assert run(dest, config, now=NOW + timedelta(days=30)) == {}
    meta = footer(dest, LAKES)
    assert meta["description"] == "Lakes of BC"
    assert meta["columns"] == {"waterbody_poly_id": "the lake's id"}
    assert meta["catalogue"]["title"] == "Freshwater Atlas - Lakes"
    # and GDAL's metadata keys, as bcdata writes them: the table comment, column comments
    gdal = pq.read_metadata(io.BytesIO(mirror_file(dest, LAKES))).metadata
    assert json.loads(gdal[b"gdal:metadata"]) == {"": {"DESCRIPTION": "lakes comments"}}
    assert json.loads(gdal[b"gdal:schema"]) == {
        "fid": "waterbody_poly_id",
        "columns": {"waterbody_poly_id": {"comment": "the lake's id"}},
    }
    entry = replicate.read_manifest(dest)["tables"][LAKES]
    assert (entry["title"], entry["publisher"]) == ("Freshwater Atlas - Lakes", "GeoBC")
    row = changes(dest, LAKES)[-1]
    assert (row["kind"], row["metadata_changed"]) == (
        "metadata",
        ["description", "comments", "columns", "catalogue"],
    )
    assert lookups == ["WHSE_BASEMAPPING.FWA_LAKES_POLY"]


def test_catalogue_partitioned(tmp_path, dest, lookups):
    source = write_source(tmp_path, {"AAAA": lakes([1], ["a"]), "BBBB": lakes([2], ["b"])})
    assert run(dest, partitioned_config(source, catalogue=LAKES)) == {}
    entry = manifest_entry(dest)
    assert (entry["title"], entry["license"]["title"]) == (
        "Freshwater Atlas - Lakes",
        "Open Government Licence",
    )
    # in the manifest only
    assert partition_footer(dest, "AAAA")["catalogue"] is None
    assert len(lookups) == 1  # once per run, not per partition


def test_catalogue_lookup_fails(tmp_path, dest, monkeypatch, caplog):
    def fail(name):
        raise ValueError("catalogue down")

    monkeypatch.setattr(replicate.bcdata.bcdc, "get_table_definition", fail)
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])})
    assert run(dest, {LAKES: config_for(source, catalogue=LAKES)[LAKES]}) == {}
    assert footer(dest, LAKES)["catalogue"] is None
    assert "no BC Data Catalogue record" in caplog.text


def test_catalogue_validated(tmp_path, monkeypatch):
    def lookup(name):
        if name == "MISSING.T":
            raise ValueError("Only tables available via WFS are supported")
        return {**DEFINITION, "catalogue": None}

    monkeypatch.setattr(replicate.bcdata.bcdc, "get_table_definition", lookup)
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])})
    config = {LAKES: config_for(source, catalogue="norecord.t")[LAKES]}
    config["whse_basemapping.fwa_lakes_poly_2"] = {
        **config[LAKES],
        "source_table": "fwa_lakes_poly",
        "catalogue": "missing.t",
    }
    problems = replicate.find_source_problems(config)
    assert problems == [
        (LAKES, "catalogue `norecord.t`: no BC Data Catalogue record"),
        (
            "whse_basemapping.fwa_lakes_poly_2",
            "catalogue `missing.t`: Only tables available via WFS are supported",
        ),
    ]


def test_catalogue_config():
    text = '["t"]\nschedule = "weekly"\nsource = "/x.zip"\nprimary_key = "id"\ncatalogue = "A.B"\n'
    with pytest.raises(replicate.ConfigError, match="catalogue must be lowercase"):
        replicate.load_config(text, table_metadata={})


def test_catalogue_lookup_retried(tmp_path, dest, monkeypatch):
    calls = []

    def lookup(name):
        calls.append(name)
        if len(calls) == 1:
            raise ValueError("catalogue down")
        return DEFINITION

    monkeypatch.setattr(replicate.bcdata.bcdc, "get_table_definition", lookup)
    source = write_source(tmp_path, {"FWA_LAKES_POLY": lakes([1], ["a"])}, mtime=1_700_000_000)
    config = {LAKES: config_for(source, catalogue=LAKES)[LAKES]}
    run(dest, config)
    assert footer(dest, LAKES)["catalogue"] is None
    assert "source_checked" not in replicate.read_manifest(dest)["tables"][LAKES]
    # the source is unchanged, but downloaded again to retry the lookup
    assert run(dest, config, now=NOW + timedelta(days=30)) == {}
    assert footer(dest, LAKES)["catalogue"]["title"] == "Freshwater Atlas - Lakes"
    assert changes(dest, LAKES)[-1]["kind"] == "metadata"
    assert "source_checked" in replicate.read_manifest(dest)["tables"][LAKES]


class _Response:
    def __init__(self, status_code, headers=None, chunks=(), fail_reading=None):
        self.status_code, self.headers = status_code, headers or {}
        self.chunks, self.fail_reading = chunks, fail_reading

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}", response=self)

    def iter_content(self, size):
        yield from self.chunks
        if self.fail_reading:
            raise self.fail_reading

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass


class _Requests:
    """Answers get() with each of results in turn (an exception is raised)"""

    def __init__(self, *results):
        self.results, self.calls = list(results), 0

    def get(self, url, **kwargs):
        self.calls += 1
        result = self.results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    def head(self, *a, **k):
        raise AssertionError("HEAD used")


@pytest.fixture
def session(monkeypatch):
    """Requests for sources go to a _Requests (set .results), with retries not waiting"""
    fake = _Requests()
    monkeypatch.setattr(filesource.requests, "get", fake.get)
    monkeypatch.setattr(filesource.requests, "head", fake.head)
    with stamina.set_testing(True, attempts=3):
        yield fake


PROBE_HEADERS = {"ETag": '"abc"', "Last-Modified": "Mon, 30 Nov 2026 02:51:03 GMT"}
URL = "https://example.com/a.zip"


def test_source_info_without_head(session):
    # pub.data.gov.bc.ca answers HEAD with 404: the ETag comes from a ranged GET
    session.results = [_Response(206, PROBE_HEADERS)]
    assert filesource.source_info(URL) == {
        "etag": '"abc"',
        "last_modified": "Mon, 30 Nov 2026 02:51:03 GMT",
    }


def test_source_info_retried(session):
    # connections from GitHub-hosted runners are at times dropped: retried
    session.results = [
        requests.ConnectionError("dropped"),
        _Response(503),
        _Response(206, PROBE_HEADERS),
    ]
    assert filesource.source_info(URL)["etag"] == '"abc"'
    assert session.calls == 3


def test_source_info_not_retried(session):
    # a wrong URL
    session.results = [_Response(404), _Response(206, PROBE_HEADERS)]
    with pytest.raises(requests.HTTPError):
        filesource.source_info(URL)
    assert session.calls == 1


def test_download_retried(session, tmp_path):
    # a connection dropped part way: downloaded again from the start
    dropped = requests.exceptions.ChunkedEncodingError("connection broken")
    session.results = [
        _Response(200, {"Content-Length": "6"}, chunks=[b"abc"], fail_reading=dropped),
        _Response(200, {"Content-Length": "6"}, chunks=[b"abc", b"def"]),
    ]
    path = tmp_path / "a.zip"
    filesource._download(URL, path)
    assert path.read_bytes() == b"abcdef"
    assert session.calls == 2


def test_short_download_retried(session, tmp_path):
    # the server closes the connection early without an error: fewer bytes than its
    # Content-Length, downloaded again
    session.results = [
        _Response(200, {"Content-Length": "6"}, chunks=[b"abc"]),
        _Response(200, {"Content-Length": "6"}, chunks=[b"abc", b"def"]),
    ]
    path = tmp_path / "a.zip"
    filesource._download(URL, path)
    assert path.read_bytes() == b"abcdef"
    assert session.calls == 2


def test_remote_listing_retried(session, monkeypatch):
    # GDAL reports a dropped connection as a missing path: retried once the URL is
    # known to exist
    session.results = [_Response(206, PROBE_HEADERS)]
    zip_path = f"/vsizip//vsicurl/{URL}"
    listings = [
        FileNotFoundError(f"Path does not exist: '{zip_path}'"),
        [f"{zip_path}/A.gdb/", f"{zip_path}/A.gdb/a00000001.gdbtable"],
    ]

    def listtree(path):
        result = listings.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    monkeypatch.setattr(filesource.pyogrio, "vsi_listtree", listtree)
    assert filesource.remote_gdal_path(URL) == f"{zip_path}/A.gdb"
    assert not listings


def test_remote_listing_missing_source(session, monkeypatch):
    # a wrong URL fails at once, without reading with GDAL
    session.results = [_Response(404)]
    monkeypatch.setattr(
        filesource.pyogrio, "vsi_listtree", lambda path: pytest.fail("listed with GDAL")
    )
    with pytest.raises(requests.HTTPError):
        filesource.remote_gdal_path(URL)
    assert session.calls == 1


# The hashes of fixed tables, written as replication writes them. A dependency update
# (pyarrow, geoarrow, geopandas, duckdb, GDAL via pyogrio, bcdata) that changes how a
# table is read, typed, ordered or hashed changes these, and would make every affected
# mirror table log a change with no change in its data. So this test fails on such an
# update's PR: update the hashes only as a decision, expecting the mirror to log those
# changes, and explain it as docs/releasing.md says. The failure message shows the new hashes to copy here. These are from
# pyarrow 26.0.1, duckdb 2.0.1, geopandas 1.2.1, shapely 2.2.0, pyogrio 0.13.0
# (GDAL 3.12.4), bcdata 0.22.0, geoarrow-pyarrow 0.3.0, numpy 2.5.5 and pandas
# 3.1.2: update this list with the hashes.
EXPECTED_HASHES = {
    LAKES: {
        "schema_hash": "sha256:5b01819b2925cf2d65f3905e9b502c5f1870ce2cc74e16b50b87b18c0aaaa10f",
        "content_hash": "sha256:ce9199ac627874254475d6c2c3c5d580e1d76af6bf4615f199e0d182b03e2e28",
    },
    CODES: {
        "schema_hash": "sha256:0436081fd685cd126db2eea3aea434840d32d8ec5b2501522bf5195958970c00",
        "content_hash": "sha256:3eb5c0766bb445af563b04467e948dee826ed197a6a51093f0957b3a8c79a2dc",
    },
    STREAMS: {
        "content_hash": "sha256:ecb7864317d26c3899b0176ded9c30ebe86e15bd87df0608f65108bef4ae99a7"
    },
}


def test_hashes_unchanged(tmp_path, dest):
    source = write_source(
        tmp_path / "tables",
        {
            "FWA_LAKES_POLY": lakes([1, 2, 3], ["a", "b", None]),
            "FWA_EDGE_TYPE_CODES": codes([(1, "x"), (2, None)]),
        },
    )
    partitioned = write_source(
        tmp_path / "partitions",
        {"AAAA": lakes([1, 2], ["a", "b"]), "BBBB": lakes([3], [None])},
    )
    assert run(dest, {**config_for(source), **partitioned_config(partitioned)}) == {}
    hashes = {
        table: {k: footer(dest, table)[k] for k in ("schema_hash", "content_hash")}
        for table in (LAKES, CODES)
    }
    # a partitioned table's: of its partitions' content hashes
    hashes[STREAMS] = {"content_hash": manifest_entry(dest)["content_hash"]}
    assert hashes == EXPECTED_HASHES
