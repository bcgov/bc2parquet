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

## Loading to PostgreSQL with ogr2ogr

Download the file first, then load the local file. Don't load from the mirror
directly (`/vsicurl/https://...`):

- GDAL doesn't retry a failed connection (`GDAL_HTTP_MAX_RETRY` only retries HTTP
  error responses, eg 503), so the load fails if any of its requests is blocked.
- A retry starts the load again, and a failed load can leave part of the table
  loaded (ogr2ogr commits in groups of features).

curl can retry any error, and a failed download leaves nothing in the database:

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
  traffic. For a partitioned table, download only the partitions needed (each
  partition's `path` is in [`manifest.json`](https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata/manifest.json)).

For partial reads (eg a spatial filter on a large file), use DuckDB, which retries
each request.
