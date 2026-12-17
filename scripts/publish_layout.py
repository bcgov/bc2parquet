"""Publish the mirror's layout: the schema files and the tile grid.

Writes schema/vN/ (layout.json, the schemas and tiles.json) and tiles.parquet, the tile
grid built from tiles.json, to the destination. Each file is written only if it differs
from the destination's (a rewrite would add an object version to a versioned bucket).

    python scripts/publish_layout.py --dest s3://bucket/prefix

The destination is --dest, or the BC2PARQUET_DEST environment variable, as for
replicate.py. Runs don't publish the layout: run this when releasing a layout version
(see docs/releasing.md), or, while in alpha, after merging a change to the schemas.

The layout version is replicate.SCHEMA_DIR's (eg schema/v0), with manifest_version
replicate.MANIFEST_VERSION. If the destination has a manifest of another version (eg
it hasn't been migrated yet), nothing is written.
"""

import argparse
import logging
import os
import sys

import replicate
import tiles

log = logging.getLogger("publish_layout")


def layout_version():
    """The layout version this code writes, eg: schema/v0 (manifest_version 0)"""
    return f"{'/'.join(replicate.SCHEMA_DIR)} (manifest_version {replicate.MANIFEST_VERSION})"


def publish_schemas(dest):
    """Write the schema files (replicate.SCHEMA_PATH) to dest, skipping those it
    already holds. Returns the paths written"""
    written = []
    for path in sorted(replicate.SCHEMA_PATH.glob("*.json")):
        if dest.put_if_changed(path.read_bytes(), *replicate.SCHEMA_DIR, path.name):
            written.append("/".join([*replicate.SCHEMA_DIR, path.name]))
    return written


def publish(dest):
    """Write the schema files and the tile grid to dest (a replicate.Destination),
    skipping those it already holds. Returns the paths written. Raises ValueError,
    writing nothing, if dest has a manifest of another version"""
    found = dest.read_json(replicate.MANIFEST).get("manifest_version", replicate.MANIFEST_VERSION)
    if found != replicate.MANIFEST_VERSION:
        raise ValueError(
            f"{dest.url(replicate.MANIFEST)} has manifest_version {found}, this code "
            f"publishes {layout_version()}: migrate or rebuild the destination first"
        )
    written = publish_schemas(dest)
    if tiles.publish(dest):
        written.append(tiles.FILE)
    return written


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--dest",
        default=os.environ.get(replicate.DEST_ENV),
        help=f"destination URI (default: ${replicate.DEST_ENV})",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format=replicate.LOG_FORMAT)
    if not args.dest:
        parser.error(f"no destination: use --dest or set ${replicate.DEST_ENV}")
    dest = replicate.Destination(args.dest)
    log.info(f"publishing layout {layout_version()} to {dest.uri}")
    try:
        written = publish(dest)
    except ValueError as e:
        log.error(e)
        sys.exit(1)
    for path in written:
        log.info(f"{path} written")
    log.info(f"{len(written)} files written, the rest unchanged")


if __name__ == "__main__":
    main()
