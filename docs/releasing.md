# Releasing bc2parquet

## Version numbers

Releases are tagged like `v1.2.0`: a major, minor and patch number.

The major number matches the version of the format of the files written to the
destination. Release `v1.x.x` writes the files described in `schema/v1/`, so anyone reading
the data against `schema/v1/` can rely on every `v1` release.

Every data file and change log row records the commit that wrote it, in
`bc2parquet_commit`. To find the release a commit belongs to, run:

```
git describe --tags --match 'v[0-9]*' <commit>
```

## Which number to raise

**Major** (`v1.4.2` → `v2.0.0`) if the change could break someone reading the data. For
example:

- a file moves or is removed
- a field in the manifest, or a column in a change log, is removed, renamed or changes type
- a value keeps its name but changes meaning

**Minor** (`v1.4.2` → `v1.5.0`) if readers can safely ignore the change. For example:

- a new field, column or file
- a dependency update that changes the files written without changing their format (the
  tests flag these)

**Patch** (`v1.4.2` → `v1.4.3`) for fixes that don't change the files written.

Before v1, bc2parquet is in alpha: `schema/v0/` can change at any time without a new major
version.

## Adding and removing tables

The tables to download are listed in `replication.toml`, so adding or removing one is a
commit like any other. It doesn't need a release: the format stays the same, and the
manifest lists the tables at the destination. A table removed from `replication.toml` stays
at the destination, marked `"replicated": false`. The `bc2parquet_commit` of each file and
change log row records the exact configuration that wrote it.

## Releasing a minor or patch version

1. Set `version` in `pyproject.toml`, and run `uv lock`.
2. Merge to `main`.
3. Tag the merge commit and push the tag:
   ```
   git tag -a v1.5.0 -m "v1.5.0"
   git push origin v1.5.0
   ```
4. Optionally, create a GitHub release from the tag that summarises the changes.

## Releasing a major version

This example goes from v1 to v2.

### Prepare the change

1. Rename `schema/v1/` to `schema/v2/` (`git mv schema/v1 schema/v2`) and make the format
   changes there.
2. In `replicate.py`, set `SCHEMA_DIR` to `("schema", "v2")` and `MANIFEST_VERSION` to `2`.
3. Replace references to `schema/v1` in `README.md`, `docs/files.md`, `tests/conftest.py`
   and the `replicate.py` docstrings.
4. Set `version` in `pyproject.toml` to `2.0.0`, then run `uv lock` and the tests.

### Choose how to move the destination to the new format

The new code won't run against a destination in the old format: it stops when the
manifest's version doesn't match. You can either:

- **Migrate the destination.** Write a script that converts the manifest, and the change
  logs if their format changed, and deletes `schema/v1/`. This keeps the full change
  history.
- **Rebuild the destination.** Delete every file under the destination prefix and load
  every table again. This is simpler, but the change history starts over from the rebuild.

Choose whichever makes sense at the time. A small manifest change is easy to migrate. A
reworked change log may not be worth converting.

### Release

1. Merge to `main`.
2. Before the next scheduled run at 09:17 UTC, disable the replicate workflow.
3. Run the migration, or delete every file under the destination prefix and start a full
   load.
4. Tag the merge commit `v2.0.0` and push the tag.
5. Re-enable the replicate workflow.
6. Create a GitHub release from the tag. Describe the format change, and say whether the
   destination was migrated or rebuilt so readers know how far back the change history goes.

Either way, the destination then holds only `schema/v2/`, as every file there is in the
new format. The v1 schemas can still be found in this repository at any `v1.x.x` tag.

## The first release (v1.0.0)

Follow the major release steps, moving from `schema/v0/` to `schema/v1/`. Also remove the
alpha wording from:

- the description in `layout.json`
- the `manifest_version` description in `manifest.schema.json`
- the comments next to `SCHEMA_DIR` and `MANIFEST_VERSION` in `replicate.py`
