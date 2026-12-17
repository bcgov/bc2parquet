# bc2parquet

[![Lifecycle:Experimental](https://img.shields.io/badge/Lifecycle-Experimental-339999)](https://github.com/bcgov/repomountie/blob/master/doc/lifecycle-badges.md)
[![Actions Status](https://github.com/bcgov/bc2parquet/actions/workflows/tests.yml/badge.svg)](https://github.com/bcgov/bc2parquet/actions?query=workflow%3ATests)

Scheduled download of BC open geographic data to parquet files on object storage - tracking changes.

**PROTOTYPE - a proof of concept generated via prompt**

## Rationale

- less load on the WFS server and BCGW (and the data is still available when the WFS is down)
- the Parquet format offers several advantages vs WFS/GeoJSON:
  + much faster bulk downloads for sources with many records
  + files are optimized for efficent data storage and retrieval
  + metadata (types, descriptions, license, etc) is embedded directly in the file
- enable change tracking and logs
- enable minor data normalization (types, ordering)

Change logs are the main driver - with the WFS, the only way to know if a dataset has
changed is to download all of it. `bc2parquet` does this on a schedule and records
exactly what changed - users can update data only when they need to, and only touch the
records that changed.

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

Or with GDAL (built with the Parquet driver):

    ogrinfo -so -al /vsicurl/https://nrs.objectstore.gov.bc.ca/<bucket>/bcdata/whse_fish.pscis_remediation_svw/whse_fish.pscis_remediation_svw.parquet

With geopandas, `gpd.read_parquet(url)` reads a URL if fsspec and aiohttp are installed.

See [Finding changed records](docs/files.md#finding-changed-records) to query the change logs.

[The docs](docs/index.qmd) show how to find, query and convert tables
in Python, R, SQL and GDAL.

The docs in `docs/` are a [Quarto](https://quarto.org) website. Their examples are
Python, R, SQL and GDAL, run with knitr: R runs the Python with reticulate, in this
project's environment. The GDAL examples need GDAL 3.13, with its Parquet driver: where
that isn't installed, they run it from Docker (`docs/_bin/gdal`), and they need `curl`
and `jq`. To render them you need R, with:

    install.packages(c(
      "bcdata", "dbplyr", "dplyr", "duckdb", "ggplot2", "jsonlite", "knitr", "remotes",
      "reticulate", "rmarkdown", "sf", "tidyr"
    ))
    remotes::install_github("mountainMath/r2parquet")

The `docs` extra installs Quarto:

    uv sync --extra docs
    uv run quarto render docs    # or quarto preview docs, to view it as you edit

Rendering runs the examples against the mirror, and stores the results in
`docs/_freeze`: commit them with the article, so building the site again runs no code
(and changes to the text alone don't need R).
`.github/workflows/docs.yml` builds the site on pull requests that change `docs/`, and
publishes it to GitHub Pages on merge.

## Running

    uv sync  # install dependencies
    uv run python scripts/replicate.py --dest DEST [--tables a,b] [--force]

| Option | |
|---|---|
| `--dest` | the destination, overriding `$BC2PARQUET_DEST` (one of the two is required) |
| `--tables` | comma separated tables to check (default: all in `replication.toml`) |
| `--force` | check tables even if they aren't due |
| `--report` | write a markdown report of failed tables (or, with `--validate`, problems found) to this file, if there are any |
| `--failed-tables` | on failure, write the failed tables to this file, in `--tables` format |
| `-v` | debug logging |
| `--validate` | check `replication.toml` instead of replicating (see [Validating](#validating)) |
| `--manifest` | with `--validate`: the mirror's `manifest.json` (URL or path), to read only the file sources that changed since they were replicated |

Example destinations:

- `/path/to/my/storage` - local storage
- `s3://<bucket>/<prefix>` - S3 or S3 compatible object storage

Credentials and endpoints come from the service's standard environment variables, eg
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_ENDPOINT_URL` for S3.

Exit codes: `0` every due table was checked, `1` one or more tables failed.

Runs don't publish the layout: the schema files (`schema/v0/`) and `tiles.parquet`, the
grid of tiles the change logs count changes in. `publish_layout.py` does. Run it when
releasing a layout version, or, while in alpha, after merging a change to the schemas.
It writes only the files that changed:

    uv run python scripts/publish_layout.py --dest DEST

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

- Tables sharing a source must share a schedule (and `day`). The source is downloaded once per run.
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

### Translations

A table's values can be normalized before they're compared and published, where the
source changes them without changing what they mean. A table with `translate = true`
is translated by `translations/<table>.sql`: DuckDB SQL ending in a `SELECT` from `source`
(the download) that names only the columns it changes. Any statements before it set it
up (eg a `CREATE TEMP MACRO`). For example, sorting a list the source gives in no fixed
order:

```sql
SELECT * REPLACE (array_to_string(list_sort(string_split(codes, ',')), ',') AS codes)
FROM source
```

- Translations change values only. A translation that drops, adds or repeats a row,
  changes a column or its type, or changes the geometry fails the table.
- Rows are sorted again after the translation, since it can change key columns.
- The file's footer, the manifest and the change log record the translation (its path
  and the hash of its SQL), so a translated table is never taken for a verbatim copy, and
  a change caused by editing a translation can be told apart from one at the source.
- Adding a translation to a mirrored table logs one change: the values it normalizes.
  Editing one logs a change only if the data changes. An edit that doesn't (eg to its
  comments) leaves the table unchanged, and the file's footer keeps naming the version
  of the translation that wrote it, which gives the same data.
- Not for partitioned tables. Each translation has a test (`tests/test_translate.py`):
  give it rows with the cases it handles, including nulls and empty values.

Normalizations only: no filtering rows, joins or derived columns, or corrections of
errors at the source (those belong with the custodian).

### Validating

Check the config against the live services:

    uv run python scripts/replicate.py --validate [--manifest URL] [--report report.md]

This checks that every WFS table exists, every `hash_columns` and `exclude_columns` column
exists, and every `catalogue` has a record. File sources are read in place (only the zip's directory and
table definitions are downloaded). Encrypted sources are only checked to exist.

With `--manifest` (the mirror's `manifest.json`, a URL or path), a file source table is
read only if its source changed (its ETag) or its options did since replication last
read it, as the manifest's `source_checked` records. Tables with `hash_columns` are always
read, since `source_checked` doesn't record them. Reading a
source in place takes many requests, and the object storage most sources are on
refuses connections from GitHub runners after many. If the manifest can't be read,
every source is read.

Exit codes: `0` valid, `3` problems found, anything else: the check could not run.

`.github/workflows/validate.yml` runs it on changes and weekly, opening an issue if it
finds problems.

## How it works

Each run reads `manifest.json` and checks the tables that are due.

Each schedule has its days: every day (daily), Mondays (weekly), the 1st of the month
(monthly), or the 1st of January, April, July and October (quarterly). A weekly or
monthly table can give its own `day` (eg `day = "tuesday"`, or `day = 15`). A table is
due if it hasn't been checked since its last scheduled day began, in Pacific time. The
first run on that day checks it, a table that misses its day is checked by the next run,
and checks on other days (a manual run, or a retry) don't move it.

A table with `schedule = "manual"` is loaded by the next run after it is added, then
checked only when a run names it (`--tables`, or the workflow's `tables` input). A
forced run of all tables (`--force`) leaves it out: a WFS table is downloaded whole on
each check.

For each due table:

1. **Download** the whole table to a temp file. A WFS download whose record count
   doesn't match the WFS's, or whose key isn't unique, is retried once. A translated
   table's values are then normalized (see [Translations](#translations)).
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
- `exclude_columns` are left out of the mirror file, so a change to them alone (eg an id
  renumbered when the source is reloaded) isn't a change to the table.
- If a download is missing the catalogue metadata the target file has, unchanged records
  are recorded as unchanged, and changed records fail the table.
- Runs must not overlap (the change log is rewritten on each change). The workflow
  uses a concurrency group.
- Tables removed from `replication.toml` are retained at the target indefinitely, marked `"replicated": false`.

## Files

    <dest>/manifest.json                            index of the tables
    <dest>/tiles.parquet                            the 10 km tiles change logs count changes in
    <dest>/schema/v0/                               the layout (layout.json), schemas and tile grid
    <dest>/<table>/<table>.parquet                  latest copy of the table
    <dest>/<table>/<table>/<partition>.parquet      or, partitioned tables: the partitions
    <dest>/<table>/changes.parquet                  change log, one row per change
    <dest>/<table>/changes.json                     the change log, without the key lists

`<table>` is the lowercase table name, eg `whse_fish.pscis_assessment_svw`.

[`schema/v0/layout.json`](schema/v0/layout.json) lists every file, with its schema.
Each file is described in [docs/files.md](docs/files.md).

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
