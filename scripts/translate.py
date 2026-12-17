"""Translations: documented normalizations of a table's values (issue #50).

A table with `translate = true` in replication.toml has its values normalized before
they're compared and published, by translations/<table>.sql. A translation is DuckDB SQL:
any statements that set it up (eg CREATE TEMP MACRO), then a SELECT over `source`, the
downloaded table, naming only the columns it changes:

    SELECT * REPLACE (lower(name) AS name) FROM source

Translations change values only. The runner checks, and fails the table otherwise, that
the translation:

- keeps every row: `source` has a row id column (ROW_ID), which SELECT * passes through
- keeps the columns and their types
- leaves the geometry as it is

The translated file is written as the download was (same schema and footer), sorted
again in the mirror's row order, since a translation can change the key columns. Its
footer records the translation (translation: its path, translation_hash: the hash of
its SQL) and the content_hash of the translated rows.
"""

import hashlib
import json
import logging
import os
import shutil
import tempfile
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
from bcdata.parquet import ZSTD_LEVEL, ContentHasher

import filesource

log = logging.getLogger(__name__)

TRANSLATE_DIR = Path(__file__).resolve().parents[1] / "translations"
# the downloaded table, as a translation reads it
SOURCE = "source"
# the row id column of SOURCE: a translation must pass it through
ROW_ID = "_bc2parquet_row"
GEOMETRY_COLUMN = filesource.GEOMETRY_COLUMN
FOOTER_KEY = b"bcdata"


class TranslationError(ValueError):
    """A translation is invalid, or changed what it mustn't"""


def sql_path(table):
    """The translation of a table"""
    return TRANSLATE_DIR / f"{table}.sql"


def relative_path(table):
    """The translation's path in the repository, as footers record it"""
    return f"{TRANSLATE_DIR.name}/{table}.sql"


def sql_hash(table):
    """The hash of a table's translation (its SQL, as bytes)"""
    return "sha256:" + hashlib.sha256(sql_path(table).read_bytes()).hexdigest()


def statements(con, sql, name):
    """The translation's setup statements and its final SELECT (queries)"""
    try:
        parsed = con.extract_statements(sql)
    except duckdb.Error as e:
        raise TranslationError(f"{name}: {e}") from e
    if not parsed or parsed[-1].type != duckdb.StatementType.SELECT:
        raise TranslationError(f"{name}: must end with a SELECT from {SOURCE}")
    return [s.query for s in parsed[:-1]], parsed[-1].query


def _describe(con, relation):
    return con.sql(f"SELECT column_name, column_type FROM (DESCRIBE {relation})").fetchall()


def run(con, sql, name):
    """Run a translation on the SOURCE view (with its ROW_ID column) into the table
    "translated", checking it kept every row, the columns and their types, and the
    geometry"""
    setup, select = statements(con, sql, name)
    for statement in setup:
        con.execute(statement)
    try:
        con.execute(f"CREATE TEMP TABLE translated AS {select}")
    except duckdb.Error as e:
        raise TranslationError(f"{name}: {e}") from e
    before, after = _describe(con, SOURCE), _describe(con, "translated")
    if after != before:
        raise TranslationError(
            f"{name}: changed the columns or their types (translations change values "
            f"only): {before} -> {after}"
        )
    q = filesource._quote(ROW_ID)
    n_source = con.sql(f"SELECT count(*) FROM {SOURCE}").fetchall()[0][0]
    n, distinct, low, high = con.sql(
        f"SELECT count(*), count(DISTINCT {q}), min({q}), max({q}) FROM translated"
    ).fetchall()[0]
    # n distinct ids from 0 to n - 1: each row of the source exactly once
    if not (n == distinct == n_source and (n == 0 or (low == 0 and high == n - 1))):
        raise TranslationError(
            f"{name}: rows dropped, added or repeated ({n_source} rows -> {n}); "
            f"translations keep every row, and pass {ROW_ID} through"
        )
    if GEOMETRY_COLUMN in dict(before):
        g = filesource._quote(GEOMETRY_COLUMN)
        moved = con.sql(
            f"SELECT count(*) FROM translated t JOIN {SOURCE} s USING ({q}) "
            f"WHERE ST_AsWKB(t.{g}) IS DISTINCT FROM ST_AsWKB(s.{g})"
        ).fetchall()[0][0]
        if moved:
            raise TranslationError(f"{name}: changed {moved} geometries")


def apply(path, table, order_by, sql=None):
    """Translate a downloaded table's file in place, returning its new footer.

    order_by: the columns that order rows sharing a position, as the file was
    written (the table's key columns: hash_columns, or the primary key). Rows are
    sorted again by them after the translation, then by their order in the download.
    sql: the translation (default: the table's file, sql_path)"""
    name = relative_path(table)
    if sql is None:
        sql = sql_path(table).read_text(encoding="utf-8")
    translation_hash = "sha256:" + hashlib.sha256(sql.encode("utf-8")).hexdigest()
    parquet = pq.ParquetFile(path)
    footer = json.loads(parquet.metadata.metadata[FOOTER_KEY])
    # the file's schema, with its metadata (geo, gdal:schema, ...) but the footer
    schema = parquet.schema_arrow
    schema = schema.with_metadata(
        {k: v for k, v in (schema.metadata or {}).items() if k != FOOTER_KEY}
    )
    with (
        tempfile.TemporaryDirectory(prefix="bc2parquet_translate_") as tmpdir,
        filesource.connect(os.path.join(tmpdir, "duckdb")) as con,
    ):
        con.execute(
            f"CREATE VIEW {SOURCE} AS SELECT * EXCLUDE (file_row_number), "
            f"file_row_number AS {filesource._quote(ROW_ID)} "
            f"FROM read_parquet({filesource._literal(str(path))}, file_row_number = true)"
        )
        run(con, sql, name)
        order = []
        if GEOMETRY_COLUMN in schema.names:
            order.append(filesource.hilbert_order(filesource._quote(GEOMETRY_COLUMN)))
        order += [
            f"ST_AsWKB({filesource._quote(c)})" if c == GEOMETRY_COLUMN else filesource._quote(c)
            for c in order_by
        ]
        order.append(filesource._quote(ROW_ID))
        staging = os.path.join(tmpdir, "staging.parquet")
        con.execute(
            f"COPY (SELECT * EXCLUDE ({filesource._quote(ROW_ID)}) FROM translated "
            f"ORDER BY {', '.join(order)}) TO {filesource._literal(staging)} "
            f"(FORMAT parquet, COMPRESSION lz4{filesource._GEO_OPTION})"
        )
        footer["translation"] = name
        footer["translation_hash"] = translation_hash
        hasher = ContentHasher(footer["schema_hash"], list(schema))
        final = os.path.join(tmpdir, "final.parquet")
        batches = pq.ParquetFile(staging).iter_batches(filesource.BATCH_SIZE)
        with pq.ParquetWriter(
            final, schema, compression="zstd", compression_level=ZSTD_LEVEL
        ) as writer:
            filesource._write_row_groups(batches, schema, writer, hasher)
            footer["content_hash"] = hasher.hexdigest()
            writer.add_key_value_metadata({FOOTER_KEY: json.dumps(footer)})
        shutil.move(final, path)
    log.info(f"{table}: translated with {name}")
    return footer
