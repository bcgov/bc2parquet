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

## Downloading only changed files

[`manifest.json`](https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata/manifest.json) gives
the `path` and `content_hash` of each table's file, or of each partition's file for a
partitioned table (see [files.md](files.md)). A `content_hash` changes only when the
data changes.

This example keeps the list of a table's files and their hashes from the last run in
an [actions/cache](https://github.com/actions/cache) (a few KB: no data), and downloads
only the files whose hash changed since. A run where nothing changed makes one
request (the manifest). The files are downloaded to `data/`, in the mirror's layout.
Later steps can process the files listed in `changed.txt` (new or changed) and
`removed.txt` (eg a partition removed):

```yaml
env:
  MIRROR: https://nrs.objectstore.gov.bc.ca/pksfbm/bcdata
  TABLE: whse_basemapping.fwa_stream_networks_sp
  CURL: curl -fsSL --connect-timeout 30 --retry 8 --retry-all-errors --retry-max-time 900

steps:
  - name: List the table's files, from the manifest
    id: files
    run: |
      $CURL -o manifest.json "$MIRROR/manifest.json"
      # "<path> <content_hash>" of each of the table's files: one, or one per partition
      jq -er --arg t "$TABLE" '
        (.tables[$t] // error("table not found: \($t)")) as $e
        | [if $e.partitions then $e.partitions[] | "\(.path) \(.content_hash)"
           else "\($e.path) \($e.content_hash)" end]
        | sort | .[]
      ' manifest.json > files.txt
      echo "hash=$(sha256sum files.txt | cut -d' ' -f1)" >> "$GITHUB_OUTPUT"

  # the list from the last run (restore-keys: the latest saved), saved again at the
  # end of the job (if it succeeds) with this run's list
  - uses: actions/cache@v6
    with:
      path: previous.txt
      key: ${{ env.TABLE }}-${{ steps.files.outputs.hash }}
      restore-keys: ${{ env.TABLE }}-

  - name: Download the files that changed
    run: |
      export LC_ALL=C  # comm compares in the order jq sorted
      touch previous.txt
      comm -13 previous.txt files.txt > changed.txt
      comm -23 <(cut -d" " -f1 previous.txt) <(cut -d" " -f1 files.txt) > removed.txt
      while read -r path content_hash; do
        mkdir -p "data/$(dirname "$path")"
        $CURL -o "data/$path" "$MIRROR/$path"
      done < changed.txt
      cp files.txt previous.txt
```

- The first run downloads every file, and lists them all as changed.
- The list is saved only if the job succeeds, so changes a failed job didn't process
  are found again by the next run.
