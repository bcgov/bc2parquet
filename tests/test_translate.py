"""Tests for translate.py: the runner's checks, and each translation in translations/"""

import tomllib

import pytest

import filesource
import replicate
import translate

FISS = "whse_fish.fiss_fish_obsrvtn_pnt_sp"


@pytest.fixture
def con():
    with filesource.connect() as con:
        yield con


def make_source(con, rows, columns):
    """The SOURCE view a translation reads, with its row id column"""
    values = ", ".join(
        "(" + ", ".join("NULL" if v is None else repr(v) for v in (i, *row)) + ")"
        for i, row in enumerate(rows)
    )
    names = ", ".join([translate.ROW_ID, *columns])
    con.execute(f"CREATE TABLE src AS SELECT * FROM (VALUES {values}) t({names})")
    con.execute(f"CREATE VIEW {translate.SOURCE} AS SELECT * FROM src")


def translated(con, columns):
    cols = ", ".join(columns)
    return con.sql(f"SELECT {cols} FROM translated ORDER BY {translate.ROW_ID}").fetchall()


def test_fiss_translation(con):
    # each list of codes sorted, and its names in the same order. Nulls, empty values,
    # single values and names without codes kept as they are; codes are sorted even
    # without names, or with names that aren't one per code (kept as they are)
    columns = ["life_stage_code", "life_stage", "activity_code", "activity", "other"]
    rows = [
        ("J,A", "Juvenile,Adult", "S,R", "Spawning,Rearing (feeding or resting)", "x"),
        ("A,F,J", "Adult,Fry,Juvenile", "R", "Rearing (feeding or resting)", "J,A"),
        (None, None, None, None, None),
        ("", "", "", "", ""),
        ("J,A", None, None, None, "x"),
        (None, "Juvenile,Adult", None, None, "x"),
        ("J,A", "Juvenile", None, None, "x"),
        ("A", "Adult", "S,R", "Spawning", "x"),
    ]
    make_source(con, rows, columns)
    translate.run(con, translate.sql_path(FISS).read_text(), FISS)
    assert translated(con, columns) == [
        ("A,J", "Adult,Juvenile", "R,S", "Rearing (feeding or resting),Spawning", "x"),
        ("A,F,J", "Adult,Fry,Juvenile", "R", "Rearing (feeding or resting)", "J,A"),
        (None, None, None, None, None),
        ("", "", "", "", ""),
        ("A,J", None, None, None, "x"),
        (None, "Juvenile,Adult", None, None, "x"),
        ("A,J", "Juvenile", None, None, "x"),
        ("A", "Adult", "R,S", "Spawning", "x"),
    ]


@pytest.mark.parametrize(
    "sql, message",
    [
        ("SELECT * FROM source WHERE name != 'b'", "rows dropped"),
        ("SELECT * FROM source UNION ALL SELECT * FROM source", "rows dropped"),
        ("SELECT * REPLACE (0 AS _bc2parquet_row) FROM source", "rows dropped"),
        ("SELECT * EXCLUDE (_bc2parquet_row) FROM source", "changed the columns"),
        ("SELECT * EXCLUDE (value) FROM source", "changed the columns"),
        ("SELECT *, 1 AS extra FROM source", "changed the columns"),
        ("SELECT * REPLACE (value::VARCHAR AS value) FROM source", "changed the columns"),
        ("CREATE TEMP TABLE x AS SELECT 1", "must end with a SELECT"),
        ("SELECT * REPLACE (no_such_column AS name) FROM source", "no_such_column"),
    ],
)
def test_checks(con, sql, message):
    make_source(con, [("a", 1), ("b", 2)], ["name", "value"])
    with pytest.raises(translate.TranslationError, match=message):
        translate.run(con, sql, "test")


def test_geometry_unchanged(con):
    con.execute(
        f"CREATE VIEW {translate.SOURCE} AS SELECT range AS {translate.ROW_ID}, "
        "ST_Point(range, 0) AS geometry FROM range(2)"
    )
    with pytest.raises(translate.TranslationError, match="changed 2 geometries"):
        translate.run(
            con, "SELECT * REPLACE (ST_Translate(geometry, 1, 0) AS geometry) FROM source", "t"
        )


def test_setup_statements(con):
    make_source(con, [("a",), ("b",)], ["name"])
    sql = "CREATE TEMP MACRO up(x) AS upper(x); SELECT * REPLACE (up(name) AS name) FROM source"
    translate.run(con, sql, "test")
    assert translated(con, ["name"]) == [("A",), ("B",)]


def test_translations_configured():
    # every translation is used by a table that sets translate, and every table that
    # sets it has one (load_config checks this second part)
    config = tomllib.loads(replicate.CONFIG_PATH.read_text())
    used = {t for t, f in config.items() if f.get("translate")}
    files = {p.stem for p in translate.TRANSLATE_DIR.glob("*.sql")}
    assert files == used
    replicate.load_config()


@pytest.mark.parametrize(
    "fields, message",
    [
        ({"translate": "yes"}, "translate must be true or false"),
        ({"translate": True}, "no translations/whse_test.untranslated.sql"),
    ],
)
def test_config(fields, message):
    text = '["whse_test.untranslated"]\nschedule = "weekly"\nhash_columns = ["name"]\n'
    text += "".join(
        f"{k} = {str(v).lower() if isinstance(v, bool) else repr(v)}\n" for k, v in fields.items()
    )
    with pytest.raises(replicate.ConfigError, match=message):
        replicate.load_config(text, table_metadata={})
