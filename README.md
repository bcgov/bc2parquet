# bc2parquet

[![Lifecycle:Experimental](https://img.shields.io/badge/Lifecycle-Experimental-339999)](https://github.com/bcgov/repomountie/blob/master/doc/lifecycle-badges.md)

Download BC open geographic data to parquet files on object storage and track changes.

**Proof of concept only, a quick prototype generated via prompt**

## Rationale

- less load on the WFS server, and the data is still available when the WFS is down
- much faster bulk downloads
- Parquet is smaller and faster to query than .gpkg/.gdb, and works with DuckDB, GDAL and geopandas
- change logs

The first three are nice to have, but change logs are the main reason for this project.
With the WFS, the only way to know if a dataset has changed is to download all of it.
bc2parquet does that on a schedule and records what changed - users can update data
only when they need to, and only the records that changed.

## Using the data

Data are downloaded to `https://nrs.objectstore.gov.bc.ca/<bucket>/bcdata`. Files can be
read over https with no credentials. Listing isn't allowed, so start from the manifest:

- `https://nrs.objectstore.gov.bc.ca/<bucket>/bcdata/manifest.json`
- `https://nrs.objectstore.gov.bc.ca/<bucket>/bcdata/whse_fish.pscis_remediation_svw/whse_fish.pscis_remediation_svw.parquet`
- `https://nrs.objectstore.gov.bc.ca/<bucket>/bcdata/whse_fish.pscis_remediation_svw/changes.json`

List the tables and when each last changed:

    curl -s https://nrs.objectstore.gov.bc.ca/<bucket>/bcdata/manifest.json \
      | jq -r '.tables | to_entries[] | select(.value.replication.replicated) | "\(.key)  \(.value.replication.changed)"'

Query a table with DuckDB:

```sql
INSTALL spatial;
LOAD spatial;
SELECT count(*), ST_AsText(ST_Extent_Agg(geometry))
FROM 'https://nrs.objectstore.gov.bc.ca/<bucket>/bcdata/whse_fish.pscis_remediation_svw/whse_fish.pscis_remediation_svw.parquet';
```

With geopandas, `gpd.read_parquet(url)` reads a URL if fsspec and aiohttp are installed.

See [Finding changed records](#finding-changed-records) to query the change logs.

## Running

    uv sync  # install dependencies
    uv run python replicate.py --dest DEST [--tables a,b] [--force]

| Option | |
|---|---|
| `--dest` | the destination, overriding `$BC2PARQUET_DEST` (one of the two is required) |
| `--tables` | comma separated tables to check (default: all in `replication.toml`) |
| `--force` | check tables even if they aren't due |
| `--report` | write a markdown report of failed tables (or, with `--validate`, problems found) to this file, if there are any |
| `--failed-tables` | on failure, write the failed tables to this file, in `--tables` format |
| `-v` | debug logging |
| `--validate` | check `replication.toml` instead of replicating (see [Validating](#validating)) |

Example destinations:

- `/path/to/my/storage` - local storage
- `s3://<bucket>/<prefix>` - S3 or S3 compatible object storage

Credentials and endpoints come from the service's standard environment variables, eg
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_ENDPOINT_URL` for S3.

Exit codes: `0` every due table was checked, `1` one or more tables failed.

`.github/workflows/replicate.yml` runs the script daily.

## Configuration

Tables and schedules are configured in `replication.toml`. The comments at the top of the
file describe every field.

By default a table is downloaded from the WFS with `bcdata`. A table with a `source` is
read from a file instead (see [File sources](#file-sources)).

Every table needs a key, to match records between checks. Give one of:

- a primary key: WFS tables use the one in
  [bcdata's table metadata](https://github.com/bcgov/bcdata_py/blob/main/src/bcdata/table_metadata.toml)
- `hash_columns`: a key is generated from these columns. It is a JSON array of their
  values (`_bcdata_key`, eg `["W0010","D",9]`), or a hash (`_bcdata_hash_key`) if the
  columns include `geometry`. The values must be unique, unless `allow_duplicates = true`

### File sources

The source is a zip file, at a URL or a local path. It must hold exactly one file
geodatabase (`.gdb` folder), GeoPackage, FlatGeobuf or GeoJSON file:

```toml
["whse_basemapping.fwa_lakes_poly"]
schedule = "monthly"
source = "https://nrs.objectstore.gov.bc.ca/itqlyp/FWA_Public/FWA_BC.zip"
primary_key = "waterbody_poly_id"
```

| Option | |
|---|---|
| `source_table` | the table's name in the source, if not the table's own name without its schema (case-insensitive) |
| `primary_key` | the key: file sources have no table metadata (or use `hash_columns`) |
| `columns` | write only these columns. The geometry is always written |
| `column_types` | cast columns, eg `{ waterbody_poly_id = "int32" }` (arrow type names). A value that doesn't fit (eg `1.5` as an integer) fails the table |
| `catalogue` | a BCGW object (eg `whse_basemapping.fwa_lakes_poly`) whose BC Data Catalogue record describes the table |
| `source_password` | the environment variable holding the zip's password |

- Tables sharing a source must share a schedule. The source is downloaded once per run.
- The source isn't downloaded while its ETag and the table's options are unchanged.
- Encrypted zips are extracted (GDAL can't read them), and the downloaded zip deleted.
- Name a table after its BCGW object only if the file's schema matches it. Otherwise
  name it after the file, eg the Digital Road Atlas tables are `transport_line`, ...

### Partitioned tables

Some sources split a table into many source tables, eg the Freshwater Atlas stream
network has one per watershed group. `partition_tables` is a regular expression
matching their names (the whole name, case-sensitive):

```toml
["whse_basemapping.fwa_stream_networks_sp"]
schedule = "monthly"
source = "https://nrs.objectstore.gov.bc.ca/itqlyp/FWA_Public/FWA_STREAM_NETWORKS_SP.zip"
partition_tables = "[A-Z]{4}"
primary_key = "linear_feature_id"
column_types = { linear_feature_id = "int64", watershed_group_id = "int32" }
```

- Each partition is written to `<table>/<table>/<partition>.parquet`.
- The table is checked and logged as one table. Only changed partitions are uploaded.
- Keys must be unique across the whole table.
- Every partition must have the same columns and types (use `column_types` if needed).
- A record that moves between partitions is logged as a delete and an insert.
- If a run fails part way through uploading, the next run uploads the missing
  partitions. If the source has changed again by then, the table fails with
  `PartialUploadError` until the change log's last row and its partitions are deleted.

### Validating

Check the config against the live services:

    uv run python replicate.py --validate [--report report.md]

This checks that every WFS table exists, every `hash_columns` and `ignore_columns` column
exists, and every `catalogue` has a record. File sources are read in place (only the zip's directory and
table definitions are downloaded). Encrypted sources are only checked to exist.

Exit codes: `0` valid, `3` problems found, anything else: the check could not run.

`.github/workflows/validate.yml` runs it on changes and weekly, opening an issue if it
finds problems.

## How it works

Each run reads `manifest.json` and checks the tables that are due. Schedules have 12
hours' slack, so a weekly table is checked at the same daily run each week.

For each due table:

1. **Download** the whole table to a temp file. A WFS download whose record count
   doesn't match the WFS's, or whose key isn't unique, is retried once.
2. **Compare** its `content_hash` with the target file's:
   - **initial**: no target file yet
   - **unchanged**: same content and metadata. Only the manifest is updated
   - **metadata**: same content, different catalogue metadata
   - **changed**: different content. The two files are diffed with fit_changedetector
3. **Log** a change (anything but unchanged) as a row in `changes.parquet`.
4. **Upload** the change files, then the target file, then the manifest.

Notes:

- A failed table is skipped and stays due. Other tables are still checked.
- A table's key can't change once keys are logged, unless `rekey = true` is set.
- An updated record is counted once, whether its attributes, geometry or both changed.
- `ignore_columns` are left out of the comparison but kept in the file.
- If a download is missing the catalogue metadata the target file has, unchanged records
  are recorded as unchanged, and changed records fail the table.
- Runs must not overlap (the change log is rewritten on each change). The workflow
  uses a concurrency group.
- Tables removed from `replication.toml` are retained at the target indefinitely, marked `"replicated": false`.

## Files

    <dest>/manifest.json                            index of the tables
    <dest>/manifest.schema.json                     the manifest's JSON Schema
    <dest>/<table>/<table>.parquet                  latest copy of the table
    <dest>/<table>/<table>/<partition>.parquet      or, partitioned tables: the partitions
    <dest>/<table>/changes.parquet                  change log, one row per change
    <dest>/<table>/changes.json                     the change log, without the key lists
    <dest>/<table>/changes/<timestamp>.parquet      changed records (keep_change_records only)

`<table>` is the lowercase table name, eg `whse_fish.pscis_assessment_svw`.
`<timestamp>` is the run's start time (`YYYYMMDDTHHMMSSZ`, UTC).

### `<table>.parquet`

GeoParquet, following the
[distribution best practices](https://github.com/opengeospatial/geoparquet/blob/main/format-specs/distributing-geoparquet.md):

- written by `bcdata.to_parquet`, or by `filesource.py` in the same format
- lowercase column names, geometry in `geometry`, EPSG:3005 (BC Albers)
- rows sorted along a Hilbert curve, in row groups of up to 50,000 rows, zstd compressed
- a table without a geometry (eg a code table) is plain Parquet
- file sources leave out the columns a geodatabase derives from the geometry (eg `Shape_Area`)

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
| `columns_selected`, `column_types`, `partition` | file sources only: the options used |

See [bcdata's `parquet.py`](https://github.com/bcgov/bcdata_py/blob/main/src/bcdata/parquet.py)
for how the hashes are computed.

### `manifest.json`

The index of the target data, and the script's state. One entry per table:

```json
{
  "manifest_version": 1,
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

[`schemas/manifest.schema.json`](schemas/manifest.schema.json) describes every field.

- `bbox` is in EPSG:3005, not longitude/latitude.
- `replication` holds the script's state. Every other field describes the target file.
- A partitioned table also has `partitions`, listing its files.
- The manifest is written just after a table's files, so for a moment it can describe the
  previous file. The `content_hash` in the file's own footer is authoritative.

### `changes.parquet`

The change log: one row per `initial`, `metadata` or `changed` check.

| Column | Type | |
|---|---|---|
| `_commit_timestamp` | timestamp[s, UTC] | the run's start time |
| `kind` | string | `initial`, `changed` or `metadata` |
| `data_changed` | bool | records or columns changed |
| `metadata_changed` | list\<string\> | catalogue fields that changed |
| `previous_*`, `current_*` | | `content_hash`, `schema_hash`, `feature_count` and `downloaded` of the two files |
| `inserted`, `deleted`, `updated`, `unchanged` | int64 | record counts (`changed` only) |
| `inserted_keys`, `deleted_keys`, `updated_keys` | list\<key\> | keys of the changed records |
| `duplicates`, `duplicate_keys_previous`, `duplicate_keys_current` | | records not compared (`allow_duplicates` only) |
| `columns_added`, `columns_removed` | list\<string\> | |
| `columns_retyped` | string | JSON: `{column: [previous type, new type]}` |
| `key_column`, `key_generated`, `hash_columns`, `allow_duplicates` | | the key |
| `rekeyed` | bool | the key changed: keys before and after don't refer to the same records |
| `ignored_columns` | list\<string\> | columns left out of the comparison |
| `dropped_null_geometry_previous`, `dropped_null_geometry_current` | int64 | records without geometry left out of a geometry-hashed comparison |
| `partitions_added`, `partitions_removed`, `partitions_changed` | list\<string\> | partitioned tables only |
| `records_file` | string | the change records file (`keep_change_records` only) |
| `bcdata_version`, `fit_changedetector_version` | string | |

`key` is the primary key's type, or string for a generated key.

### `changes.json`

The change log without the key lists, as JSON.

### `changes/<timestamp>.parquet`

Only for tables with `keep_change_records = true`: the full rows of the changed records,
as a Delta Lake change data feed. The table's columns plus `_change_type` (`insert`,
`delete`, `update_preimage`, `update_postimage`) and `_commit_timestamp`.

### Finding changed records

With DuckDB, in a table's folder (a URL works in place of each file name).

The counts of each change:

```sql
SELECT _commit_timestamp, kind, inserted, deleted, updated
FROM 'changes.parquet'
ORDER BY _commit_timestamp;
```

Every changed key:

```sql
SELECT _commit_timestamp, 'inserted' AS change, unnest(inserted_keys) AS id FROM 'changes.parquet'
UNION ALL
SELECT _commit_timestamp, 'deleted', unnest(deleted_keys) FROM 'changes.parquet'
UNION ALL
SELECT _commit_timestamp, 'updated', unnest(updated_keys) FROM 'changes.parquet'
ORDER BY _commit_timestamp, change, id;
```

The current version of records updated since a date (`_commit_timestamp` is UTC, so give
the time zone):

```sql
SELECT *
FROM 'whse_fish.pscis_assessment_svw.parquet'
WHERE stream_crossing_id IN (
    SELECT unnest(updated_keys)
    FROM 'changes.parquet'
    WHERE _commit_timestamp >= TIMESTAMPTZ '2026-12-01 00:00:00+00'
);
```

For a generated key of attribute columns (`_bcdata_key`), match with DuckDB's
`json_array()` of the `hash_columns`:

```sql
SELECT *
FROM 'whse_forest_tenure.ften_managed_licence_poly_svw.parquet'
WHERE json_array(forest_file_id, map_block_id, amendment_id, ml_type_code, life_cycle_status_code)
  IN (SELECT unnest(updated_keys) FROM 'changes.parquet');
```

- Deleted records aren't in the target file. Their rows are kept only with
  `keep_change_records`.
- Hashed keys (`_bcdata_hash_key`) can't be looked up in the target file.
- Check `rekeyed` before comparing keys across changes.

## Publishing on S3

Uploads have no ACLs, so files are only as public as the bucket allows. This bucket
policy allows anonymous reads of the destination prefix only. Save it as `policy.json`:

```json
{"Version": "2012-10-17",
 "Statement": [{
   "Sid": "PublicRead",
   "Effect": "Allow",
   "Principal": "*",
   "Action": "s3:GetObject",
   "Resource": "arn:aws:s3:::<bucket>/<prefix>/*"
 }]}
```

Apply it (NRS object storage needs the older AWS CLI):

    uvx --from 'awscli<1.37' aws s3api get-bucket-policy --bucket <bucket>   # check for an existing policy first
    uvx --from 'awscli<1.37' aws s3api put-bucket-policy --bucket <bucket> --policy file://policy.json

`put-bucket-policy` replaces the whole policy. If the bucket has one, add the statement to it.
