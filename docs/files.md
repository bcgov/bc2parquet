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
- file sources leave out the columns a geodatabase derives from the geometry (eg `Shape_Area`,
  or `geometry_area` and `geometry_len` in BCGW exports)

For GDAL (eg QGIS, ogr2ogr), an integer primary key is set as the FID, and the table and
column comments are in GDAL's metadata keys. With `ogr2ogr` to PostgreSQL, column comments
need `--config OGR2OGR_USE_ARROW_API NO`.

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

| Field | |
|---|---|
| `source` | the table name |
| `feature_count` | number of records |
| `downloaded` | download time (UTC) |
| `primary_key` | the primary key, if any |
| `schema_hash`, `content_hash` | hashes of the schema, and of the schema and every value |
| `description`, `comments`, `columns`, `catalogue` | from the BC Data Catalogue record |
| `bcdata_version`, `integer_columns_inferred` | WFS tables only |
| `source_url`, `source_table`, `source_etag`, `source_last_modified` | file sources only: the zip and its version |
| `columns_selected` | the columns written, if not every column (`columns` or `exclude_columns`) |
| `column_types`, `partition` | file sources only: the options used |

See [bcdata's `parquet.py`](https://github.com/bcgov/bcdata_py/blob/main/src/bcdata/parquet.py)
for how the hashes are computed.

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
with its Arrow type (`x-arrow-type`). The descriptions are also in the file, as each
column's field metadata.

| Column | Type | |
|---|---|---|
| `checked` | timestamp[ms, UTC] | when the change was found: the start of the run that checked the table |
| `previous_downloaded`, `current_downloaded` | string | when the two files were downloaded (ISO 8601, UTC). The change happened at the source between them |
| `kind` | string | `initial`, `changed` or `metadata` |
| `data_changed` | bool | records or columns changed |
| `metadata_changed` | list\<string\> | catalogue fields that changed |
| `previous_*`, `current_*` | | `content_hash`, `schema_hash` and `feature_count` of the two files |
| `inserted`, `deleted`, `updated`, `unchanged` | int64 | record counts (`changed` only) |
| `inserted_keys`, `deleted_keys`, `updated_keys` | list\<key\> | keys of the changed records |
| `changed_tiles` | list\<struct\> | where the changed records are: for each 10 km tile with changes, its bounds (`xmin`, `ymin`, `xmax`, `ymax`, EPSG:3005) and the number of records `inserted`, `deleted` and `updated` in it. A record is counted in every tile it touches: inserted records where they are, deleted records where they were, updated records in both. Tiles are aligned to the Hectares BC 100 m grid. Null when no changed record has a geometry |
| `duplicates`, `duplicate_keys_previous`, `duplicate_keys_current` | | records not compared (`allow_duplicates` only) |
| `columns_added`, `columns_removed` | list\<string\> | |
| `columns_retyped` | string | JSON: `{column: [previous type, new type]}` |
| `key_column`, `key_generated`, `hash_columns`, `allow_duplicates` | | the key |
| `rekeyed` | bool | the key changed: keys before and after don't refer to the same records |
| `ignored_columns` | list\<string\> | columns left out of the comparison: their type changed |
| `dropped_null_geometry_previous`, `dropped_null_geometry_current` | int64 | records without geometry left out of a geometry-hashed comparison |
| `partitions_added`, `partitions_removed`, `partitions_changed` | list\<string\> | partitioned tables only |
| `bcdata_version`, `fit_changedetector_version` | string | |
| `bc2parquet_commit` | string | the [bc2parquet](https://github.com/bcgov/bc2parquet) commit the run used |

`key` is the primary key's type, or string for a generated key.

## `changes.json`

The change log without the key lists and `changed_tiles`, as JSON, also described by
[`schema/v0/changes.schema.json`](../schema/v0/changes.schema.json).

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

Where records changed, as the number of changes in each tile over the whole log:

```sql
INSTALL spatial; LOAD spatial;
SELECT ST_MakeEnvelope(t.xmin, t.ymin, t.xmax, t.ymax) AS tile,
       sum(t.inserted) AS inserted, sum(t.deleted) AS deleted, sum(t.updated) AS updated
FROM (SELECT unnest(changed_tiles) AS t FROM 'changes.parquet')
GROUP BY ALL;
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
- Hashed keys (`_bcdata_hash_key`) can't be looked up in the target file.
- Check `rekeyed` before comparing keys across changes.
