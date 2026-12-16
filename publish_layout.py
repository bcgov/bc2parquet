"""Publish the mirror's layout: the schema files and the tile grid.

Writes schema/vN/ (layout.json, the schemas and tiles.json) and tiles.parquet, the tile
grid built from tiles.json, to the destination. Each file is written only if it differs
from the destination's (a rewrite would add an object version to a versioned bucket).

    python publish_layout.py --dest s3://bucket/prefix

The destination is --dest, or the BC2PARQUET_DEST environment variable, as for
replicate.py. Run it when releasing a layout version (see docs/releasing.md), or to
publish schema changes before the next run. While in alpha, runs also publish the
schema files, but never tiles.parquet.
"""

import argparse
import logging
import os

import replicate
import tiles

log = logging.getLogger("publish_layout")


def publish(dest):
    """Write the schema files and the tile grid to dest (a replicate.Destination),
    skipping those it already holds. Returns the paths written"""
    written = replicate.publish_schemas(dest)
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
    written = publish(replicate.Destination(args.dest))
    for path in written:
        log.info(f"{path} written")
    log.info(f"{len(written)} files written, the rest unchanged")


if __name__ == "__main__":
    main()
