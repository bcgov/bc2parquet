# Releasing bc2parquet

## Releases

bc2parquet is released only when the format of the files written to the destination
changes. Release `v1` writes the files described in `schema/v1/`, so anyone reading the
data against `schema/v1/` can rely on it until `v2`.

Everything else, including fixes, new tables and dependency updates, is merged to `main`
and runs from there without a release. Every data file and change log row records the
commit that wrote it, in `bc2parquet_commit`. To find the release a commit belongs to, run:

```
git describe --tags --match 'v[0-9]*' <commit>
```

Before v1, bc2parquet is in alpha: `schema/v0/` can change at any time without a new
release.

## Changes that need a release

Release a new version if a change could break someone reading the data. For example:

- a file moves or is removed
- a field in the manifest, or a column in a change log, is removed, renamed or changes type
- a value keeps its name but changes meaning

New fields, columns or files that readers can safely ignore don't need a release: add them
to the current `schema/vN/`.

## Dependency updates that change the files written

An update to a library that reads, types, orders or hashes tables can change the hashes
of files whose data hasn't changed. Every affected table then logs a change on the next
run. `test_hashes_unchanged` in `tests/test_filesource.py` fails the update's PR when this
happens.

To accept such an update:

1. In the update's PR, add a commit that sets `EXPECTED_HASHES` to the new hashes and
   updates the library versions listed above it. In the commit message, name the library
   and version, list the tables that will log a change with no change in their data, and
   say why.
2. Merge the PR with a merge commit, not a squash, so that commit stays in the history
   that `bc2parquet_commit` points readers to.

## Releasing a new version

This example goes from v1 to v2.

### Prepare the change

1. Rename `schema/v1/` to `schema/v2/` (`git mv schema/v1 schema/v2`) and make the format
   changes there.
2. In `replicate.py`, set `SCHEMA_DIR` to `("schema", "v2")` and `MANIFEST_VERSION` to `2`.
3. Replace references to `schema/v1` in `README.md`, `docs/files.md`, `tests/conftest.py`,
   the `replicate.py` docstrings and `tiles.py` (`SPEC_PATH`).
4. Set `version` in `pyproject.toml` to `"2"`, then run `uv lock` and the tests.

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
2. Before the next scheduled run, disable the replicate workflow.
3. Run the migration, or delete every file under the destination prefix and start a full
   load.
4. Publish the layout, the schema files and the tile grid (`tiles.parquet`, from the new
   `tiles.json`): `uv run python publish_layout.py --dest DEST`. Runs don't write the
   grid. After a migration it's unchanged unless the grid changed; after a rebuild it's
   missing until written.
5. Tag the merge commit and push the tag:
   ```
   git tag -a v2 -m "v2"
   git push origin v2
   ```
6. Re-enable the replicate workflow.
7. Create a GitHub release from the tag. Describe the format change, and say whether the
   destination was migrated or rebuilt so readers know how far back the change history goes.

Either way, the destination then holds only `schema/v2/`, as every file there is in the
new format. The v1 schemas can still be found in this repository at the `v1` tag.

## The first release (v1)

Follow the steps above, moving from `schema/v0/` to `schema/v1/`. Also remove the alpha
wording from:

- the description in `layout.json`
- the `manifest_version` description in `manifest.schema.json`
- the comments next to `SCHEMA_DIR` and `MANIFEST_VERSION` in `replicate.py`

Also stop runs publishing the schema files (#39). In alpha, `run()` writes `schema/v0/`
at the start of every run (skipping unchanged files), because the schemas change with
ordinary merges. From v1 they change only with a new version, so write them only on
release: drop `publish_schemas` from `run()`, leaving `publish_layout.py` (step 4 of the
release) to publish them.
