# Files

The files bc2parquet writes for each table, and how to read them.
[`schema/v0/layout.json`](../schema/v0/layout.json) lists every file the mirror holds, with
its schema.

## `<table>.parquet`

GeoParquet, following the
[distribution best practices](https://github.com/opengeospatial/geoparquet/blob/main/format-specs/distributing-geoparquet.md):

- written by `bcdata.to_parquet`, or by `filesource.py` in the same format
- lowercase column names, geometry in `geometry`, EPSG:3005 (BC Albers)
- rows sorted along a Hilbert curve, in row groups of up to 50,000 rows, zstd compressed
- a table without a geometry (eg a code table) is plain Parquet
- columns derived from the geometry are left out: compute them from the geometry (eg
  `ST_Area`, `ST_Length`, or `geometry.area` and `.length` in geopandas). That's the
  BCGW's `feature_area_sqm` and `feature_length_m` in every table, the columns a
  geodatabase derives from the geometry in file sources (eg `Shape_Area`, or
  `geometry_area` and `geometry_len` in BCGW exports), and a few others named in
  `replication.toml` (eg FTEN's `feature_area`). Columns recorded or kept by the source's
  own model (eg the Freshwater Atlas's `area_ha` and `length_metre`) are kept
- otherwise the source's values, except in translated tables: their values are
  normalized where the source changes them without changing what they mean (eg a list it
  gives in no fixed order, sorted). The footer's `translation` names the translation, in
  [`translations/`](https://github.com/bcgov/bc2parquet/tree/main/translations), and the
  manifest lists it too

For GDAL (eg QGIS, ogr2ogr), an integer primary key is set as the FID, and the table and
column comments are in GDAL's metadata keys. With `ogr2ogr` to PostgreSQL, column comments
need `--config OGR2OGR_USE_ARROW_API NO`.

`ogr2ogr` to a new table keeps the key as the table's primary key. To append to an existing
table whose primary key is the key, use `-preserve_fid`: without it, the key is left out, and
the load fails or, where the key column has a default (eg a table `ogr2ogr` created), the
records get new keys.

The footer's `bcdata` key is a JSON object describing the download:

```python
import json
import pyarrow.parquet as pq

meta = json.loads(pq.read_metadata("whse_fish.pscis_assessment_svw.parquet").metadata[b"bcdata"])
```

```sql
-- DuckDB
SELECT decode(value) FROM parquet_kv_metadata('whse_fish.pscis_assessment_svw.parquet')
WHERE decode(key) = 'bcdata';
```

bcdata's [`footer.schema.json`](https://github.com/bcgov/bcdata_py/blob/v0.22.0/src/bcdata/schemas/footer.schema.json) describes its fields (the
tests check every file written against it). File sources add fields of their own:

| Field | |
|---|---|
| `source_url`, `source_table`, `source_etag`, `source_last_modified` | the zip and its version |
| `column_types`, `partition` | the options used |

In file sources, `bcdata_version` is the bcdata whose format the file follows. The change
log row for each version of a file records the
[bc2parquet](https://github.com/bcgov/bc2parquet) commit that wrote it, in
`bc2parquet_commit`.

Translated tables (WFS or file sources) add:

| Field | |
|---|---|
| `translation` | the translation the values were normalized with, eg `translations/whse_fish.fiss_fish_obsrvtn_pnt_sp.sql` |
| `translation_hash` | the hash of its SQL. `content_hash` is of the translated rows |

These name the version of the translation that wrote the file. A translation edited
without changing the data (eg its comments) isn't recorded until the data next changes,
since the file isn't replaced.

bcdata's `schema_hash` and `ContentHasher`
([`parquet.py`](https://github.com/bcgov/bcdata_py/blob/v0.22.0/src/bcdata/parquet.py))
compute the hashes, for WFS tables and file sources alike.

## `manifest.json`

The index of the target data, and the script's state. One entry per table:

```json
{
  "manifest_version": 0,
  "updated": "2026-11-30T09:17:00+00:00",
  "tables": {
    "whse_fish.pscis_assessment_svw": {
      "title": "PSCIS Assessments",
      "catalogue_url": "https://catalogue.data.gov.bc.ca/dataset/…",
      "license": {"title": "…", "url": "…"},
      "publisher": "…",
      "source_url": "https://openmaps.gov.bc.ca/geo/pub/wfs",
      "path": "whse_fish.pscis_assessment_svw/whse_fish.pscis_assessment_svw.parquet",
      "size": 4812345,
      "etag": "\"…\"",
      "changes": "whse_fish.pscis_assessment_svw/changes.json",
      "feature_count": 21154,
      "geometry_types": ["Point"],
      "bbox": [ … ],
      "primary_key": "stream_crossing_id",
      "schema_hash": "…",
      "content_hash": "…",
      "downloaded": "2026-11-23T09:20:41+00:00",
      "replication": {
        "replicated": true,
        "status": "unchanged",
        "checked": "2026-11-30T09:17:00+00:00",
        "changed": "2026-11-23T09:17:00+00:00"
      }
    }
  }
}
```

[`schema/v0/manifest.schema.json`](../schema/v0/manifest.schema.json) describes every field.

- `bbox` is in EPSG:3005, not longitude/latitude.
- `replication` holds the script's state. Every other field describes the target file.
- A partitioned table also has `partitions`, listing its files.
- The manifest is written just after a table's files, so for a moment it can describe the
  previous file. The `content_hash` in the file's own footer is authoritative.

## `changes.parquet`

The change log: one row per `initial`, `metadata` or `changed` check.
[`schema/v0/changes.schema.json`](../schema/v0/changes.schema.json) describes every column,
with its Arrow type (`x-arrow-type`). The first columns say when:

- `checked`: when the change was found, the start of the run that checked the table
- `previous_downloaded`, `current_downloaded`: when the two files were downloaded. The
  change happened at the source between them

In a translated table, `previous_translation_hash` and `current_translation_hash` record
the translation each file was normalized with. Where they differ, the change can come from
the translation (eg one added or edited), not only from the source. An edit to a
translation that doesn't change the data isn't logged. Keys, like the
values, are the translated ones.

## `changes.json`

The change log without the key lists and `changed_tiles`, as JSON, also described by
[`schema/v0/changes.schema.json`](../schema/v0/changes.schema.json).

## `tiles.parquet`

In the mirror's root: the 10 km tiles the change logs count changed records in
(`changed_tiles`), as GeoParquet: each tile's id (`tile`) and square (`geometry`,
EPSG:3005). [`schema/v0/tiles.json`](../schema/v0/tiles.json) specifies the grid: 175
columns by 158 rows from the origin of the province's
[raster standard](https://www2.gov.bc.ca/assets/gov/environment/natural-resource-stewardship/nr-laws-policy/risc/raster_standard.pdf)
(159587.5, 173787.5), so they align with the Hectares BC 100 m grid. Join on `tile` to
map `changed_tiles`. A tile's id is its lower-left corner in 100 m cells from that
origin, `row * 100000 + column`, so it doesn't depend on the tile size.
The grid changes only with a new layout version; `publish_layout.py` writes it.

## Finding changed records

With DuckDB, in a table's folder (a URL works in place of each file name).

The counts of each change:

```sql
SELECT checked, kind, inserted, deleted, updated
FROM 'changes.parquet'
ORDER BY checked;
```

Every changed key:

```sql
SELECT checked, 'inserted' AS change, unnest(inserted_keys) AS id FROM 'changes.parquet'
UNION ALL
SELECT checked, 'deleted', unnest(deleted_keys) FROM 'changes.parquet'
UNION ALL
SELECT checked, 'updated', unnest(updated_keys) FROM 'changes.parquet'
ORDER BY checked, change, id;
```

The current version of records updated since a date (`checked` is UTC, so give the time
zone):

```sql
SELECT *
FROM 'whse_fish.pscis_assessment_svw.parquet'
WHERE stream_crossing_id IN (
    SELECT unnest(updated_keys)
    FROM 'changes.parquet'
    WHERE checked >= TIMESTAMPTZ '2026-12-01 00:00:00+00'
);
```

Where records changed, as the number of changes in each tile over the whole log, with
the tiles' squares from `tiles.parquet`:

```sql
SELECT tile, tiles.geometry, inserted, deleted, updated
FROM (
    SELECT t.tile, sum(t.inserted) AS inserted, sum(t.deleted) AS deleted,
           sum(t.updated) AS updated
    FROM (SELECT unnest(changed_tiles) AS t FROM 'changes.parquet')
    GROUP BY t.tile
)
JOIN '../tiles.parquet' AS tiles USING (tile);
```

For a generated key of attribute columns (`_bcdata_key`), match with DuckDB's
`json_array()` of the `hash_columns`:

```sql
SELECT *
FROM 'whse_forest_tenure.ften_managed_licence_poly_svw.parquet'
WHERE json_array(forest_file_id, map_block_id, amendment_id, ml_type_code, life_cycle_status_code)
  IN (SELECT unnest(updated_keys) FROM 'changes.parquet');
```

- Deleted records aren't in the target file: only their keys are logged, and the tiles
  they were in counted (`changed_tiles`).
- Tiles outside the grid aren't listed in `changed_tiles`: a changed record there isn't
  counted, and one partly inside is counted only in its tiles inside the grid.
- Hashed keys (`_bcdata_hash_key`) can't be looked up in the target file.
- Check `rekeyed` before comparing keys across changes.
