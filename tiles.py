"""The tiles change logs count changed records in, and the grid file of them.

schema/v0/tiles.json specifies the grid: SIZE squares in CRS from ORIGIN, the common
raster cell origin of the province's raster standard (2008), so they line up with the
Hectares BC 100 m grid and the provincial hectare rasters (eg castor, FAIB). The grid
is COLUMNS by ROWS tiles, covering both the Hectares BC extent (to 1,881,187.5,
1,748,187.5) and bcdata.parquet.BC_BOUNDS (to 1,900,000, 1,750,000).

A tile's id is its lower-left corner in CELL (Hectares BC) cells from the origin:
row * ID_ROW + column, so ids don't depend on the tile size or the grid's extent.
Readers needn't decode them: FILE, in the mirror's root, holds each tile's id and
square. The grid changes only with a new layout version, so FILE isn't written by
replicate.py's runs, but once per layout version, by this script:

    python tiles.py --dest s3://bucket/prefix

The destination is --dest, or the BC2PARQUET_DEST environment variable, as for
replicate.py. FILE is written only if it differs from the destination's.
"""

import argparse
import io
import json
import logging
import math
import os
from pathlib import Path

import geoarrow.pyarrow as ga
import numpy
import pyarrow
import pyarrow.parquet as pq
import pyproj
import shapely
from bcdata.parquet import ZSTD_LEVEL

import filesource

log = logging.getLogger("tiles")

SPEC_PATH = Path(__file__).resolve().parent / "schema" / "v0" / "tiles.json"
_spec = json.loads(SPEC_PATH.read_text())
SIZE = _spec["size"]
ORIGIN = tuple(_spec["origin"])
COLUMNS = _spec["columns"]
ROWS = _spec["rows"]
CELL = _spec["id"]["cell_size"]
ID_ROW = _spec["id"]["row_multiplier"]
CRS = _spec["crs"]
FILE = "tiles.parquet"
# ids need tiles to start on cell edges, and rows of fewer than ID_ROW cells
if SIZE % CELL or COLUMNS * SIZE // CELL >= ID_ROW:
    raise ValueError(
        f"{SPEC_PATH}: size must be a multiple of id.cell_size, and columns * size / "
        "cell_size less than id.row_multiplier"
    )

CHANGE_KINDS = ("inserted", "deleted", "updated")
# an element of a change log's changed_tiles
TYPE = pyarrow.struct([("tile", pyarrow.int64())] + [(c, pyarrow.int64()) for c in CHANGE_KINDS])


def indexes(geometries):
    """The tiles each geometry (in CRS) intersects: a set of (column, row) for each,
    empty for a missing or empty geometry. A geometry on a tile edge is in the tile
    above or to the right of it"""
    x0, y0 = ORIGIN
    result = []
    for geometry, (xmin, ymin, xmax, ymax) in zip(geometries, shapely.bounds(geometries)):
        if math.isnan(xmin):
            result.append(set())
            continue
        c0, r0 = math.floor((xmin - x0) / SIZE), math.floor((ymin - y0) / SIZE)
        c1 = max(c0, math.ceil((xmax - x0) / SIZE) - 1)
        r1 = max(r0, math.ceil((ymax - y0) / SIZE) - 1)
        tiles = [(c, r) for c in range(c0, c1 + 1) for r in range(r0, r1 + 1)]
        if len(tiles) > 1:
            # the tiles the geometry touches, not every tile its bounding box covers
            xs = numpy.array([x0 + c * SIZE for c, _ in tiles])
            ys = numpy.array([y0 + r * SIZE for _, r in tiles])
            boxes = shapely.box(xs, ys, xs + SIZE, ys + SIZE)
            tiles = [t for t, hit in zip(tiles, shapely.intersects(geometry, boxes)) if hit]
        result.append(set(tiles))
    return result


def tile_id(column, row):
    """The id of the tile at (column, row) of the grid, or None outside it: its
    lower-left corner in CELL cells from ORIGIN, row * ID_ROW + column"""
    if 0 <= column < COLUMNS and 0 <= row < ROWS:
        cells = SIZE // CELL
        return row * cells * ID_ROW + column * cells
    return None


def changed_tiles(counts):
    """changed_tiles of a change log row, from the number of changed records in each
    tile ({(column, row): {change: count}}, or None for a table without geometry):
    each tile's id and counts, in id order. None when no tile has changes. Tiles
    outside the grid are left out, with a warning"""
    if not counts:
        return None
    by_id = {tile_id(c, r): n for (c, r), n in counts.items()}
    if by_id.pop(None, None) is not None:
        log.warning("changes outside the tile grid are not counted in changed_tiles")
    return [
        {"tile": t, **{k: by_id[t].get(k, 0) for k in CHANGE_KINDS}} for t in sorted(by_id)
    ] or None


def grid():
    """The tile grid as GeoParquet bytes: each tile's id ("tile") and square
    ("geometry", in CRS), in id order"""
    rows, columns = numpy.divmod(numpy.arange(COLUMNS * ROWS), COLUMNS)
    ids = numpy.array([tile_id(c, r) for c, r in zip(columns, rows)], dtype=numpy.int64)
    x0, y0 = ORIGIN
    xs = x0 + columns * SIZE
    ys = y0 + rows * SIZE
    boxes = shapely.box(xs, ys, xs + SIZE, ys + SIZE)
    crs_json = pyproj.CRS.from_user_input(CRS).to_json_dict()
    bbox = (x0, y0, x0 + COLUMNS * SIZE, y0 + ROWS * SIZE)
    geo = filesource._geo_metadata(crs_json, ["Polygon"], bbox)
    geometry_type = ga.wkb().with_crs(json.dumps(crs_json))
    schema = pyarrow.schema(
        [("tile", pyarrow.int64()), ("geometry", geometry_type)],
        metadata={"geo": json.dumps(geo)},
    )
    table = pyarrow.table(
        [ids, geometry_type.wrap_array(pyarrow.array(shapely.to_wkb(boxes)))], schema=schema
    )
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd", compression_level=ZSTD_LEVEL)
    return buffer.getvalue()


def publish(dest):
    """Write FILE, the grid, to dest (a replicate.Destination) unless it already holds
    it. Returns whether it wrote"""
    return dest.put_if_changed(grid(), FILE)


def main():
    import replicate  # imports this module: only needed here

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
    log.info(f"{FILE} {'written' if written else 'unchanged'}")


if __name__ == "__main__":
    main()
