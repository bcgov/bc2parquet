# Reading the mirror from GitHub Actions

Connections from GitHub-hosted runners to BC government servers, including the object
storage the mirror is on, are at times refused or dropped for several minutes
([bcdata_py #264](https://github.com/bcgov/bcdata_py/issues/264)). On 2026-12-04, a
runner's connections to the object storage failed for about 3 minutes, then
succeeded. A job reading the mirror should retry for longer than that.

## DuckDB

DuckDB's `httpfs` retries failed connections, both its first request for a file and
its reads of the data. Its defaults give up within about 2 seconds (3 retries), so
increase them:

```sql
INSTALL httpfs;
LOAD httpfs;
SET http_timeout = 30;          -- seconds per attempt (the default)
SET http_retries = 6;           -- default 3
SET http_retry_wait_ms = 5000;  -- default 100
SET http_retry_backoff = 2;     -- default 4: waits of 5, 10, 20, 40, 80 and 160 seconds

SELECT count(*)
FROM 'https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata/whse_fish.pscis_assessment_svw/whse_fish.pscis_assessment_svw.parquet';
```

This keeps trying for about 5 to 9 minutes. Each request is retried on its own, so a
block in the middle of a query is covered too.

## GDAL (ogr2ogr)

GDAL doesn't retry a failed connection: `GDAL_HTTP_MAX_RETRY` only retries HTTP error
responses (eg 503). Reading a file in place (`/vsicurl/https://...`) fails if any of its
requests is blocked.

Download the file with curl, which can retry any error, then read the local file:

```bash
curl -fL --connect-timeout 30 --retry 8 --retry-all-errors --retry-max-time 900 \
  -o pscis_assessment.parquet \
  https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata/whse_fish.pscis_assessment_svw/whse_fish.pscis_assessment_svw.parquet
ogr2ogr -f PostgreSQL PG:"$DATABASE_URL" pscis_assessment.parquet
```

- Without `--retry-delay`, curl waits 1 second before the first retry and doubles
  the wait each time.
- `--retry-all-errors` needs curl 7.71 or later. GitHub-hosted runners have it.
- A load reads the whole file anyway, so downloading it first costs no extra
  traffic.

To read in place anyway (eg a spatial filter on a large file), wrap the command in a
retry loop, and set `GDAL_HTTP_CONNECTTIMEOUT=30` so a blocked connection fails in 30
seconds rather than about 2 minutes.

## Downloading only changed tables

[`manifest.json`](https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata/manifest.json) gives
each table's `content_hash`, which changes only when the table's data changes. Keying
an [actions/cache](https://github.com/actions/cache) on it means a run downloads a
table only after it changes, and otherwise makes one request (the manifest):

```yaml
env:
  MIRROR: https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata
  TABLE: whse_fish.pscis_assessment_svw
  CURL: curl -fsSL --connect-timeout 30 --retry 8 --retry-all-errors --retry-max-time 900

steps:
  - name: Read the table's version from the manifest
    id: version
    run: |
      $CURL -o manifest.json "$MIRROR/manifest.json"
      hash=$(jq -er --arg t "$TABLE" '.tables[$t].content_hash' manifest.json)
      echo "hash=$hash" >> "$GITHUB_OUTPUT"

  - uses: actions/cache@v6
    id: cache
    with:
      path: data/${{ env.TABLE }}.parquet
      key: ${{ env.TABLE }}-${{ steps.version.outputs.hash }}

  - name: Download the table
    if: steps.cache.outputs.cache-hit != 'true'
    run: |
      mkdir -p data
      $CURL -o "data/$TABLE.parquet" "$MIRROR/$TABLE/$TABLE.parquet"
```

The whole mirror is about 11 GB, most of it Freshwater Atlas tables.
A repository's cache holds 10 GB. A partitioned table has no single file: its
manifest entry lists each partition's `path` and `content_hash` (see
[files.md](files.md)).
