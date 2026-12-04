# Change records (`keep_change_records`)

Optional, and not currently implemented.

With `keep_change_records = true` in `replication.toml` (default false), each `changed`
check of a table also writes the full rows of the records that changed:

    <dest>/<table>/changes/<timestamp>.parquet

`<timestamp>` is the run's start time (`YYYYMMDDTHHMMSSZ`, UTC). The change log row's
`records_file` column gives the file's path, relative to the table's folder. Without the
option, the change log has the counts and keys of the changed records, but not the
records themselves. Deleted records aren't in the target file, so this is the only place
their rows are kept.

## Format

The rows from the previous and current files, laid out as a Delta Lake change data feed:
the table's columns plus

| Column | |
|---|---|
| `_change_type` | `insert` (the current row), `delete` (the previous row), `update_preimage` and `update_postimage` (the previous and current rows of an updated record) |
| `_commit_timestamp` | matches the change log row |

- Rows are ordered by change type, then key, with each update's preimage before its
  postimage.
- Columns are the current file's, then any found only in the previous file. Columns
  whose type changed in a way that can't be compared are written as strings, so both
  files' rows fit one schema.
- A generated key is included as its column (`_bcdata_key` or `_bcdata_hash_key`).
- GeoParquet 2.0 with the native geometry type (plain Parquet for a table without a
  geometry), but not spatially sorted, and written as a single row group.

Uploads are ordered so every uploaded target file has a change log row: the change
records file first, then `changes.parquet`, `changes.json` and the target file.
