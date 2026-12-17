"""Tests for replicate.py, against a local destination folder and an
in-memory object store (obstore MemoryStore, which like S3 or Azure has no folders).

Downloads are faked: each test provides the GeoDataFrame a download returns, written
with the "bcdata" footer metadata that bcdata.to_parquet adds.
"""

import hashlib
import io
import json
from datetime import UTC, datetime, timedelta

import duckdb
import geopandas as gpd
import obstore
import pandas as pd
import pyarrow
import pyarrow.parquet as pq
import pytest
from shapely.geometry import LineString, Point

import replicate
import tiles

pytest.importorskip("fit_changedetector")


TABLE = "whse_test.keyed"
HASHED = "whse_test.hashed"
TABLE_METADATA = {TABLE: {"primary_key": "id"}, HASHED: {"request_sort_key": "id"}}
CONFIG = {
    TABLE: {"schedule": "weekly"},
    HASHED: {"schedule": "weekly", "hash_columns": ["name", "geometry"]},
}
NOW = datetime(2026, 11, 24, 6, 0, tzinfo=UTC)


def gdf(ids, names, geoms=None, values=None):
    data = {"id": ids, "name": names}
    if values is not None:
        data["value"] = values
    if geoms is None:
        geoms = [Point(1000000 + i, 1000000) for i in ids]
    return gpd.GeoDataFrame(data, geometry=geoms, crs="EPSG:3005")


def catalogue(license_title):
    """A BC Data Catalogue record, as bcdata's footer holds it"""
    return {
        "title": "Test table",
        "url": "https://catalogue.data.gov.bc.ca/dataset/test",
        "license": {"title": license_title, "url": None},
        "publisher": "Test publisher",
    }


class FakeDownload:
    """Stands in for bcdata.to_parquet, writing the GeoDataFrame set for each table"""

    def __init__(self):
        self.data = {}
        # catalogue metadata written to each table's footer, {table: {field: value}}
        self.metadata = {}
        # download time written to the footer
        self.downloaded = NOW.isoformat()

    def source_state(self, table):
        # as Download's for a WFS table
        return None

    def __call__(self, table, out_path):
        df = self.data[table]
        df.to_parquet(out_path)
        meta = pq.read_metadata(out_path).metadata
        table_ = pq.read_table(out_path)
        content_hash = "sha256:" + hashlib.sha256(df.to_json().encode()).hexdigest()
        # as bcdata's footer.schema.json describes it (checked in conftest)
        bcdata_meta = {
            "source": table,
            "source_url": "https://openmaps.gov.bc.ca/geo/pub/wfs",
            "content_hash": content_hash,
            "schema_hash": "sha256:" + "0" * 64,
            "feature_count": len(df),
            "downloaded": self.downloaded,
            "bcdata_version": "test",
            "primary_key": TABLE_METADATA.get(table, {}).get("primary_key"),
            "columns_selected": None,
            "description": "a test table",
            "comments": None,
            "columns": {"id": "the id", "name": "a name"},
            "catalogue": catalogue("OGL-BC"),
            **self.metadata.get(table, {}),
        }
        pq.write_table(
            table_.replace_schema_metadata({**meta, b"bcdata": json.dumps(bcdata_meta)}),
            out_path,
        )
        return out_path


@pytest.fixture(params=["local", "memory"])
def dest(request, tmp_path):
    if request.param == "memory":
        return replicate.Destination("memory://mirror", store=obstore.store.MemoryStore())
    return replicate.Destination(str(tmp_path / "mirror"))


@pytest.fixture
def download():
    return FakeDownload()


def run(dest, download, now=NOW, **kwargs):
    return replicate.run(
        dest, CONFIG, download=download, table_metadata=TABLE_METADATA, now=now, **kwargs
    )


def read_table(dest, *parts):
    return pq.read_table(io.BytesIO(dest.read_bytes(*parts)))


def read_gdf(dest, *parts):
    return gpd.read_parquet(io.BytesIO(dest.read_bytes(*parts)))


def listed(dest, *parts):
    """Paths of the files under a folder of the destination"""
    prefix = dest.key(*parts)
    return [o["path"] for o in obstore.list(dest.store, prefix=prefix).collect()]


def manifest_tables(dest):
    """The manifest's entries, with their replication state fields beside the others"""
    return replicate.read_manifest(dest)["tables"]


def changes(dest, table):
    """Rows of a table's change log"""
    return [{**r, "_table": table} for r in read_table(dest, table, "changes.parquet").to_pylist()]


# ---- configuration ----


def test_bundled_config_is_valid():
    config = replicate.load_config()
    assert "whse_fish.pscis_assessment_svw" in config


@pytest.mark.parametrize(
    "toml, message",
    [
        ('["whse_test.keyed"]\nschedule = "hourly"', "schedule must be one of"),
        ('["whse_test.keyed"]\nschedule = "weekly"\nhash_columns = ["a"]', "remove hash_columns"),
        ('["whse_test.hashed"]\nschedule = "weekly"', "add hash_columns"),
        ('["whse_test.hashed"]\nschedule = "weekly"\nhash_columns = []', "list of column names"),
        ('["whse_test.hashed"]\nschedule = "weekly"\nhash_columns = ["A"]', "lowercase"),
        ('["whse_test.keyed"]\nschedule = "weekly"\nquery = "x"', "Unknown field"),
        ('["whse_test.keyed"]\nschedule = "weekly"\nrekey = 1', "true or false"),
        ('["whse_test.keyed"]\nschedule = "weekly"\nday = "mon"', "must be a day of the week"),
        ('["whse_test.keyed"]\nschedule = "weekly"\nday = 1', "must be a day of the week"),
        ('["whse_test.keyed"]\nschedule = "monthly"\nday = 29', "1 to 28"),
        ('["whse_test.keyed"]\nschedule = "monthly"\nday = "monday"', "1 to 28"),
        ('["whse_test.keyed"]\nschedule = "monthly"\nday = true', "1 to 28"),
        ('["whse_test.keyed"]\nschedule = "daily"\nday = "monday"', "only to weekly and monthly"),
        ('["whse_test.keyed"]\nschedule = "manual"\nday = 1', "only to weekly and monthly"),
        ('["WHSE_TEST.KEYED"]\nschedule = "weekly"', "lowercase"),
        (
            '["whse_test.keyed"]\nschedule = "weekly"\nallow_duplicates = true',
            "only with hash_columns",
        ),
        (
            '["whse_test.hashed"]\nschedule = "weekly"\nhash_columns = ["a"]\nallow_duplicates = 1',
            "true or false",
        ),
        ('["whse_test.keyed"]\nschedule = "weekly"\nexclude_columns = ["id"]', "primary key"),
        (
            '["whse_test.hashed"]\nschedule = "weekly"\nhash_columns = ["a"]\nexclude_columns = ["a"]',
            "both hash_columns and exclude_columns",
        ),
        (
            '["whse_test.keyed"]\nschedule = "weekly"\nexclude_columns = ["geometry"]',
            "can't include the geometry",
        ),
        (
            '["whse_test.keyed"]\nschedule = "weekly"\nexclude_columns = "objectid"',
            "must be a list",
        ),
    ],
)
def test_config_errors(toml, message):
    with pytest.raises(replicate.ConfigError, match=message):
        replicate.load_config(toml, table_metadata=TABLE_METADATA)


def test_key_config_generated_key_column():
    # a key of attribute columns is their values, readable; a key with the geometry is
    # hashed
    table = "whse_test.hashed"
    values = replicate.key_config(table, {"schedule": "weekly", "hash_columns": ["a", "b"]}, {})
    assert values == replicate.KeyConfig(replicate.VALUE_KEY, ["a", "b"])
    with_geometry = replicate.key_config(
        table, {"schedule": "weekly", "hash_columns": ["a", "geometry"]}, {}
    )
    assert with_geometry.column == replicate.HASH_KEY


def test_is_due():
    assert replicate.is_due({"schedule": "weekly"}, None, NOW)  # never checked
    assert replicate.is_due({"schedule": "weekly"}, {}, NOW)


def test_is_due_daily():
    fields = {"schedule": "daily"}
    run = pacific(2026, 12, 8, 2, 20)
    # yesterday's run, even if it ran late: due
    assert replicate.is_due(fields, checked_at(2026, 12, 7, 23, 59), run)
    # checked today (eg a manual run after midnight): not due until tomorrow
    assert not replicate.is_due(fields, checked_at(2026, 12, 8, 0, 30), run)


def test_is_due_quarterly():
    fields = {"schedule": "quarterly"}
    # due from the 1st of January, April, July and October
    checked = checked_at(2026, 12, 9, 2, 20)
    assert not replicate.is_due(fields, checked, pacific(2026, 12, 31, 23, 0))
    assert replicate.is_due(fields, checked, pacific(2027, 1, 1, 2, 20))
    checked = checked_at(2027, 1, 1, 2, 20)
    assert not replicate.is_due(fields, checked, pacific(2027, 3, 31, 2, 20))
    assert replicate.is_due(fields, checked, pacific(2027, 4, 1, 2, 20))
    assert replicate.is_due(fields, checked_at(2027, 6, 30, 2, 20), pacific(2027, 7, 1, 2, 20))


def pacific(*args):
    return datetime(*args, tzinfo=replicate.SCHEDULE_TIMEZONE)


def checked_at(*args):
    return {"checked": pacific(*args).astimezone(UTC).isoformat()}


def test_is_due_weekday():
    fields = {"schedule": "weekly", "day": "monday"}
    run = pacific(2026, 12, 7, 2, 20)  # Monday
    assert replicate.is_due(fields, checked_at(2026, 12, 4, 2, 20), run)
    assert replicate.is_due(fields, checked_at(2026, 12, 6, 23, 59, 59), run)
    # already checked today, eg by a manual run
    assert not replicate.is_due(fields, checked_at(2026, 12, 7, 0, 0), run)
    # checked Monday afternoon: due next Monday, not before
    checked = checked_at(2026, 12, 7, 13, 30)
    assert not replicate.is_due(fields, checked, pacific(2026, 12, 13, 23, 0))
    assert replicate.is_due(fields, checked, pacific(2026, 12, 14, 2, 20))
    # missed Monday (eg the check failed): due on Tuesday
    assert replicate.is_due(fields, checked_at(2026, 11, 30, 2, 20), pacific(2026, 12, 8, 2, 20))
    # checked on Thursday by a forced run: not due again until Monday
    checked = checked_at(2026, 12, 10, 13, 0)
    assert not replicate.is_due(fields, checked, pacific(2026, 12, 13, 2, 20))
    assert replicate.is_due(fields, checked, pacific(2026, 12, 14, 2, 20))


def test_is_due_day_of_month():
    fields = {"schedule": "monthly", "day": 1}
    run = pacific(2026, 12, 1, 2, 20)
    assert replicate.is_due(fields, checked_at(2026, 11, 1, 2, 20), run)
    assert not replicate.is_due(fields, checked_at(2026, 12, 1, 0, 0), run)
    # checked on 20 November: due from 1 December, and still due on the 31st
    assert replicate.is_due(fields, checked_at(2026, 11, 20, 2, 20), pacific(2026, 12, 31, 2, 20))
    assert not replicate.is_due(
        fields, checked_at(2026, 12, 2, 2, 20), pacific(2026, 12, 31, 2, 20)
    )
    # before the 15th of January: December's 15th counts
    fields = {"schedule": "monthly", "day": 15}
    checked = checked_at(2026, 12, 20, 2, 20)
    assert not replicate.is_due(fields, checked, pacific(2027, 1, 14, 23, 59))
    assert replicate.is_due(fields, checked, pacific(2027, 1, 15, 0, 0))


def test_default_days():
    # weekly tables on Monday, monthly on the 1st, unless they give a day
    weekly = {"schedule": "weekly"}
    assert replicate.is_due(weekly, checked_at(2026, 12, 6, 23, 0), pacific(2026, 12, 7, 2, 20))
    assert not replicate.is_due(
        weekly, checked_at(2026, 12, 7, 2, 20), pacific(2026, 12, 13, 23, 0)
    )
    monthly = {"schedule": "monthly"}
    assert replicate.is_due(monthly, checked_at(2026, 11, 30, 2, 20), pacific(2026, 12, 1, 2, 20))
    assert not replicate.is_due(
        monthly, checked_at(2026, 12, 1, 2, 20), pacific(2026, 12, 31, 2, 20)
    )
    own = {"schedule": "weekly", "day": "friday"}
    assert not replicate.is_due(own, checked_at(2026, 12, 4, 2, 20), pacific(2026, 12, 7, 2, 20))


def test_day_start():
    # midnight Pacific, whatever the offset from UTC
    fields = {"schedule": "weekly", "day": "monday"}
    start = replicate.day_start(fields, datetime(2026, 7, 8, 12, 0, tzinfo=UTC))
    assert start == pacific(2026, 7, 6)
    # a run late on Sunday UTC is still Sunday in Pacific time: last Monday counts
    start = replicate.day_start(fields, pacific(2026, 12, 13, 20, 0).astimezone(UTC))
    assert start == pacific(2026, 12, 7)


def test_is_due_manual():
    fields = {"schedule": "manual"}
    assert replicate.is_due(fields, None, NOW)  # its initial load
    checked = {"checked": (NOW - timedelta(days=1000)).isoformat()}
    assert not replicate.is_due(fields, checked, NOW)


def test_manual_schedule(dest, download):
    config = {**CONFIG, TABLE: {"schedule": "manual"}}

    def run_manual(now, **kwargs):
        replicate.run(
            dest, config, download=download, table_metadata=TABLE_METADATA, now=now, **kwargs
        )
        return manifest_tables(dest)[TABLE]["checked"]

    download.data = {TABLE: gdf([1], ["a"]), HASHED: gdf([1], ["a"])}
    # loaded by the first run
    assert run_manual(NOW) == NOW.isoformat()
    # not by later runs, even forced, while scheduled tables are
    later = NOW + timedelta(days=400)
    assert run_manual(later, force=True) == NOW.isoformat()
    assert manifest_tables(dest)[HASHED]["checked"] == later.isoformat()
    # checked when named
    download.data[TABLE] = gdf([1, 2], ["a", "b"])
    latest = later + timedelta(days=1)
    assert run_manual(latest, tables=[TABLE]) == latest.isoformat()
    assert changes(dest, TABLE)[-1]["inserted_keys"] == [2]


# ---- replication ----


def test_initial_unchanged_changed(dest, download):
    download.data = {
        TABLE: gdf([1, 2, 3], ["a", "b", "c"]),
        HASHED: gdf([1, 2], ["a", "b"]),
    }
    assert run(dest, download) == {}
    assert dest.exists(TABLE, f"{TABLE}.parquet")
    state = manifest_tables(dest)
    assert state[TABLE]["status"] == "initial"
    assert changes(dest, TABLE)[0]["kind"] == "initial"

    # not due again within the week
    later = NOW + timedelta(days=1)
    assert run(dest, download, now=later) == {}
    assert manifest_tables(dest)[TABLE]["checked"] == state[TABLE]["checked"]

    # due, same data: no new change record
    later = NOW + timedelta(days=7)
    assert run(dest, download, now=later) == {}
    assert manifest_tables(dest)[TABLE]["status"] == "unchanged"
    assert len(changes(dest, TABLE)) == 1

    # changed: 2 modified, 3 deleted, 4 added
    download.data[TABLE] = gdf([1, 2, 4], ["a", "B", "d"])
    later = NOW + timedelta(days=14)
    assert run(dest, download, now=later) == {}
    record = changes(dest, TABLE)[-1]
    assert record["kind"] == "changed"
    assert record["data_changed"]
    assert record["checked"] == later
    assert (record["key_column"], record["key_generated"]) == ("id", False)
    assert record["hash_columns"] is None
    assert not record["allow_duplicates"]
    assert (record["previous_feature_count"], record["current_feature_count"]) == (3, 3)
    assert (record["inserted"], record["deleted"], record["updated"]) == (1, 1, 1)
    assert record["unchanged"] == 1
    assert record["inserted_keys"] == [4]
    assert record["deleted_keys"] == [3]
    assert record["updated_keys"] == [2]
    assert record["bc2parquet_commit"] == replicate.bc2parquet_commit()
    assert len(record["bc2parquet_commit"]) == 40  # the tests run from a checkout
    # changes.json: the log without the keys, readable
    summary = dest.read_json(TABLE, "changes.json")
    assert summary["table"] == TABLE
    assert [c["kind"] for c in summary["changes"]] == ["initial", "changed"]
    last = summary["changes"][-1]
    assert last["checked"] == later.isoformat()
    assert (last["inserted"], last["deleted"], last["updated"]) == (1, 1, 1)
    assert not any(k.endswith("_keys") or k.startswith("duplicate_keys") for k in last)
    assert list(last)[:4] == [  # log column order
        "checked",
        "previous_downloaded",
        "current_downloaded",
        "kind",
    ]
    # the mirror is the new download
    assert len(read_gdf(dest, TABLE, f"{TABLE}.parquet")) == 3


def test_generated_key(dest, download):
    download.data = {HASHED: gdf([1, 2, 3], ["a", "b", "c"])}
    run(dest, download, tables=[HASHED])
    # one record renamed (hash changes: deleted + new), one moved
    download.data[HASHED] = gdf(
        [1, 12, 13],
        ["a", "x", "c"],
        geoms=[Point(1000001, 1000000), Point(1000002, 1000000), Point(5, 5)],
    )
    assert run(dest, download, now=NOW + timedelta(days=7), tables=[HASHED]) == {}
    record = changes(dest, HASHED)[-1]
    assert record["key_generated"]
    assert record["key_column"] == replicate.HASH_KEY
    assert record["hash_columns"] == ["name", "geometry"]
    # a unchanged, b->x and c moved: deleted + new
    assert record["unchanged"] == 1
    assert (record["inserted"], record["deleted"]) == (2, 2)
    # the mirror file has no generated key
    assert replicate.HASH_KEY not in read_gdf(dest, HASHED, f"{HASHED}.parquet").columns
    # the keys are hashes
    assert [len(record[f"{t}_keys"]) for t in ("inserted", "deleted", "updated")] == [2, 2, 0]
    assert all(isinstance(k, str) for k in record["inserted_keys"])
    assert record["duplicate_keys_previous"] is None
    # the log has a row for each change, the initial load first
    assert [r["kind"] for r in changes(dest, HASHED)] == ["initial", "changed"]
    assert changes(dest, HASHED)[0]["inserted_keys"] is None


def test_regenerated_id_is_a_change(dest, download):
    # a regenerated id is an attribute change: leave it out with exclude_columns
    config = {HASHED: {"schedule": "weekly", "hash_columns": ["name", "geometry"]}}
    download.data = {HASHED: gdf([1, 2], ["a", "b"])}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA}
    replicate.run(dest, config, now=NOW, **kwargs)
    download.data[HASHED] = gdf(
        [11, 12], ["a", "b"], geoms=[Point(1000001, 1000000), Point(1000002, 1000000)]
    )
    replicate.run(dest, config, now=NOW + timedelta(days=7), **kwargs)
    assert changes(dest, HASHED)[-1]["updated"] == 2


def test_download_wfs_options(tmp_path, monkeypatch):
    # columns: every column in the WFS schema but exclude_columns and the BCGW's
    # feature_area_sqm and feature_length_m, so a column the source adds later is
    # still downloaded (when none is left out, every column: None). sortby: a
    # hash_columns table is sorted by them (not the geometry), then its sort key
    # (otherwise bcdata's sort: None)
    class WFS:
        def get_schema(self, table):
            if table == TABLE.upper():
                return {
                    "properties": {
                        "ID": "decimal",
                        "OBJECTID": "decimal",
                        "NEW": "string",
                        "FEATURE_AREA_SQM": "decimal",
                        "FEATURE_LENGTH_M": "decimal",
                    }
                }
            assert table == HASHED.upper()
            return {"properties": {"NAME": "string", "OBJECTID": "decimal"}}

        def get_sortkey(self, table):
            assert table == HASHED.upper()
            return "OBJECTID"

    requested = {}

    def to_parquet(table, out_path, columns=None, sortby=None):
        requested[table] = (columns, sortby)
        return out_path

    monkeypatch.setattr(replicate.bcdata.wfs, "BCWFS", WFS)
    monkeypatch.setattr(replicate.bcdata, "to_parquet", to_parquet)
    config = {
        TABLE: {"schedule": "weekly", "exclude_columns": ["objectid"]},
        HASHED: {"schedule": "weekly", "hash_columns": ["name", "geometry"]},
    }
    download = replicate.Download(config, str(tmp_path))
    download(TABLE, str(tmp_path / "keyed.parquet"))
    download(HASHED, str(tmp_path / "hashed.parquet"))
    assert requested == {TABLE: (["id", "new"], None), HASHED: (None, "NAME,OBJECTID")}


def test_generated_key_null_geometry(dest, download):
    download.data = {HASHED: gdf([1, 2], ["a", "b"], geoms=[Point(1, 1), None])}
    run(dest, download, tables=[HASHED])
    download.data[HASHED] = gdf([1, 2], ["a", "c"], geoms=[Point(1, 1), None])
    run(dest, download, now=NOW + timedelta(days=7), tables=[HASHED])
    record = changes(dest, HASHED)[-1]
    assert record["dropped_null_geometry_previous"] == 1
    assert record["dropped_null_geometry_current"] == 1


def test_int_float_flip(dest, download):
    # bcdata writes a numeric column as int64 only when every value is whole
    download.data = {TABLE: gdf([1, 2], ["a", "b"], values=[1, 2])}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = gdf([1, 2], ["a", "b"], values=[1.0, 2.5])
    assert run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE]) == {}
    record = changes(dest, TABLE)[-1]
    assert json.loads(record["columns_retyped"]) == {"value": ["int64", "double"]}
    retyped = dest.read_json(TABLE, "changes.json")["changes"][-1]["columns_retyped"]
    assert retyped == {"value": ["int64", "double"]}
    assert record["columns_added"] == record["columns_removed"] == []
    assert record["updated"] == 1
    assert record["unchanged"] == 1


@pytest.mark.parametrize("hash_columns", [["value"], ["name", "value"], ["id", "value"]])
def test_generated_key_ignores_inferred_type(dest, download, hash_columns):
    # bcdata infers int64 or double per download: a whole number hashes the same
    config = {HASHED: {"schedule": "weekly", "hash_columns": hash_columns}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA, "tables": [HASHED]}
    # the first diff compares two int64 files, so 3 is logged with the key of an
    # integer column
    download.data = {HASHED: gdf([1, 2], ["a", "b"], values=[1, 2])}
    replicate.run(dest, config, now=NOW, **kwargs)
    download.data[HASHED] = gdf([1, 2], ["a", "b"], values=[1, 3])
    replicate.run(dest, config, now=NOW + timedelta(days=7), **kwargs)
    first = changes(dest, HASHED)[-1]
    assert (first["inserted"], first["deleted"], first["unchanged"]) == (1, 1, 1)
    # then int64 to double: 1 still matches 1.0, and 3 is deleted under the key it
    # was inserted with
    download.data[HASHED] = gdf([1, 2], ["a", "b"], values=[1.0, 2.5])
    replicate.run(dest, config, now=NOW + timedelta(days=14), **kwargs)
    second = changes(dest, HASHED)[-1]
    assert (second["inserted"], second["deleted"], second["unchanged"]) == (1, 1, 1)
    assert second["deleted_keys"] == first["inserted_keys"]


def test_failure_does_not_stop_other_tables(dest, download):
    download.data = {HASHED: gdf([1], ["a"])}  # no data for TABLE: its download fails
    failures = run(dest, download)
    assert list(failures) == [TABLE]
    state = manifest_tables(dest)
    assert state[HASHED]["status"] == "initial"
    # a failed table is listed with its error, but not checked (still due)
    assert state[TABLE]["last_failure"] == {
        "time": NOW.isoformat(),
        "error": failures[TABLE].splitlines()[0],
    }
    assert "checked" not in state[TABLE]
    assert "path" not in state[TABLE]

    # fixed: the failure is cleared
    download.data[TABLE] = gdf([1], ["a"])
    assert run(dest, download, now=NOW + timedelta(hours=1)) == {}
    assert "last_failure" not in manifest_tables(dest)[TABLE]


def test_failed_tables_file(tmp_path):
    # read back by the workflow's retry job as its --tables
    path = tmp_path / "failed.txt"
    replicate.write_failed_tables({TABLE: "error", HASHED: "error"}, path)
    assert path.read_text() == f"{HASHED},{TABLE}\n"


def test_download_check_error_retried(dest, download):
    calls = []

    def flaky(table, out_path):
        calls.append(table)
        if len(calls) == 1:
            raise replicate.DownloadCheckError("edited during download")
        return download(table, out_path)

    download.data = {TABLE: gdf([1], ["a"])}
    assert run(dest, flaky, tables=[TABLE]) == {}
    assert len(calls) == 2


def test_unknown_table(dest, download):
    with pytest.raises(replicate.ConfigError, match="Not in replication.toml"):
        run(dest, download, tables=["whse_test.other"])


def test_modified_geometry_is_update(dest, download):
    download.data = {TABLE: gdf([1], ["a"], geoms=[Point(1, 1)])}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = gdf([1], ["a"], geoms=[Point(2, 2)])
    run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    record = changes(dest, TABLE)[-1]
    assert (record["inserted"], record["deleted"], record["updated"]) == (0, 0, 1)
    assert record["updated_keys"] == [1]


def tile(column, row, inserted=0, deleted=0, updated=0):
    return {
        "tile": row * 100 * 100_000 + column * 100,
        "inserted": inserted,
        "deleted": deleted,
        "updated": updated,
    }


# a point in tile (column, row), on the 10 km grid aligned to Hectares BC
def in_tile(column, row, dx=500):
    return Point(159587.5 + column * 10_000 + dx, 173787.5 + row * 10_000 + 500)


def test_change_log_tiles(dest, download):
    # changed records are counted in each tile they touch: deleted records where they
    # were, inserted ones where they are, updated ones in both (once in a tile)
    download.data = {
        TABLE: gdf(
            [1, 2, 3, 5],
            ["a", "b", "c", "e"],
            geoms=[
                in_tile(100, 50),
                in_tile(100, 50, 600),
                in_tile(100, 50, 700),
                in_tile(100, 50, 800),
            ],
        )
    }
    run(dest, download, tables=[TABLE])
    assert changes(dest, TABLE)[0]["changed_tiles"] is None  # initial load: nothing compared
    # 1 renamed, 2 moved to (101, 50), 3 deleted, 4 inserted in (102, 50), 5 loses its
    # geometry, 6 inserted: a diagonal line through (100, 50), (100, 51) and (101, 51)
    # but not (101, 50), which its bounding box covers. 7 inserted on the edge between
    # (100, 50) and (101, 50): in (101, 50)
    x, y = 159587.5 + 100 * 10_000, 173787.5 + 50 * 10_000
    download.data[TABLE] = gdf(
        [1, 2, 4, 5, 6, 7],
        ["A", "b", "d", "e", "f", "g"],
        geoms=[
            in_tile(100, 50),
            in_tile(101, 50),
            in_tile(102, 50),
            None,
            LineString([(x + 5_000, y + 6_000), (x + 15_000, y + 16_000)]),
            Point(x + 10_000, y + 500),
        ],
    )
    run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    row = changes(dest, TABLE)[-1]
    assert (row["inserted_keys"], row["deleted_keys"], row["updated_keys"]) == (
        [4, 6, 7],
        [3],
        [1, 2, 5],
    )
    # in id order: row by row
    assert row["changed_tiles"] == [
        tile(100, 50, inserted=1, deleted=1, updated=3),
        tile(101, 50, inserted=1, updated=1),
        tile(102, 50, inserted=1),
        tile(100, 51, inserted=1),
        tile(101, 51, inserted=1),
    ]
    # changes.json leaves them out, as the keys
    last = dest.read_json(TABLE, "changes.json")["changes"][-1]
    assert "changed_tiles" not in last


def test_change_log_tiles_outside_grid(dest, download):
    # a changed record outside the grid isn't counted: it has no tile id
    download.data = {TABLE: gdf([1], ["a"], geoms=[in_tile(100, 50)])}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = gdf([1, 2], ["a", "b"], geoms=[in_tile(100, 50), in_tile(175, 50)])
    run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    row = changes(dest, TABLE)[-1]
    assert row["inserted_keys"] == [2]
    assert row["changed_tiles"] is None


def test_tile_grid(dest, download):
    # a run doesn't write the grid: publish_layout.py does, once per layout version
    download.data = {TABLE: gdf([1], ["a"], geoms=[in_tile(100, 50)])}
    run(dest, download, tables=[TABLE])
    assert not dest.exists("tiles.parquet")
    assert tiles.publish(dest) is True
    assert tiles.publish(dest) is False  # unchanged: not written again
    # a tile's id is its lower-left corner in 100 m cells from the origin,
    # row * 100000 + column
    grid = gpd.read_parquet(io.BytesIO(dest.read_bytes("tiles.parquet")))
    assert grid.crs.to_epsg() == 3005
    assert len(grid) == 175 * 158
    assert grid.tile.is_monotonic_increasing
    by_id = grid.set_index("tile").geometry
    assert by_id[0].bounds == (159587.5, 173787.5, 169587.5, 183787.5)
    assert by_id[500_010_000].contains(in_tile(100, 50))  # row 5000, column 10000
    for tile, geometry in by_id.items():
        x, y = 159587.5 + (tile % 100_000) * 100, 173787.5 + (tile // 100_000) * 100
        assert geometry.bounds[:2] == (x, y)
    assert grid.total_bounds.tolist() == [159587.5, 173787.5, 1909587.5, 1753787.5]


def test_change_log_tiles_no_geometry(dest, download):
    download.data = {TABLE: pd.DataFrame({"id": [1, 2], "name": ["a", "b"]})}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = pd.DataFrame({"id": [1, 3], "name": ["A", "c"]})
    run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    row = changes(dest, TABLE)[-1]
    assert (row["inserted_keys"], row["deleted_keys"], row["updated_keys"]) == ([3], [2], [1])
    assert row["changed_tiles"] is None


def test_duplicates_allowed(dest, download):
    # two records with the same hashed values can't be paired between files:
    # the first is compared, the second only counted
    config = {HASHED: {**CONFIG[HASHED], "allow_duplicates": True}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA, "tables": [HASHED]}
    download.data = {HASHED: gdf([1, 2, 3], ["a", "a", "b"], geoms=[Point(1, 1)] * 3)}
    assert replicate.run(dest, config, now=NOW, **kwargs) == {}
    download.data[HASHED] = gdf([1, 2, 3], ["a", "a", "c"], geoms=[Point(1, 1)] * 3)
    assert replicate.run(dest, config, now=NOW + timedelta(days=7), **kwargs) == {}
    record = changes(dest, HASHED)[-1]
    assert record["allow_duplicates"]
    counts = ("inserted", "deleted", "updated", "unchanged", "duplicates")
    assert [record[c] for c in counts] == [1, 1, 0, 1, 2]
    # each file's uncompared duplicate is listed by its key (the hash of "a")
    assert len(record["duplicate_keys_previous"]) == len(record["duplicate_keys_current"]) == 1
    assert record["duplicate_keys_previous"] == record["duplicate_keys_current"]


def test_duplicates_not_allowed(dest, download):
    # by default a generated key that isn't unique fails the table - on any
    # download, including the first
    download.data = {HASHED: gdf([1, 2], ["a", "a"], geoms=[Point(1, 1)] * 2)}
    failures = run(dest, download, tables=[HASHED])
    assert "DuplicateKeyError" in failures[HASHED]
    assert "allow_duplicates" in failures[HASHED]
    assert not dest.exists(HASHED, f"{HASHED}.parquet")


def test_key_type_change_keeps_log(dest, download):
    # switching a table from its integer primary key to hash_columns: the earlier
    # rows' keys are converted to strings, and the history stays in one log
    download.data = {TABLE: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = gdf([1, 2], ["a", "c"])
    run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    assert changes(dest, TABLE)[-1]["updated_keys"] == [2]

    config = {TABLE: {"schedule": "weekly", "hash_columns": ["name"], "rekey": True}}
    kwargs = {"download": download, "table_metadata": {TABLE: {}}, "tables": [TABLE]}
    download.data[TABLE] = gdf([1, 2], ["a", "d"])
    assert replicate.run(dest, config, now=NOW + timedelta(days=14), **kwargs) == {}
    rows = changes(dest, TABLE)
    assert [r["key_column"] for r in rows] == ["id", "id", replicate.VALUE_KEY]
    assert [r["rekeyed"] for r in rows] == [False, False, True]
    assert rows[1]["updated_keys"] == ["2"]
    assert (rows[2]["inserted_keys"], rows[2]["deleted_keys"]) == (['["d"]'], ['["c"]'])
    log_schema = read_table(dest, TABLE, "changes.parquet").schema
    assert log_schema.field("updated_keys").type == replicate.list_of(pyarrow.string())


def test_rekey(dest, download, caplog):
    # editing hash_columns changes every generated key: once keys are logged, refused
    # without rekey
    download.data = {HASHED: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[HASHED])
    download.data[HASHED] = gdf([1, 2], ["a", "x"])
    run(dest, download, now=NOW + timedelta(days=7), tables=[HASHED])
    assert changes(dest, HASHED)[-1]["inserted_keys"]
    edited = {HASHED: {**CONFIG[HASHED], "hash_columns": ["name"]}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA, "tables": [HASHED]}
    download.data[HASHED] = gdf([1, 2], ["a", "c"])
    failures = replicate.run(dest, edited, now=NOW + timedelta(days=14), **kwargs)
    assert "RekeyError" in failures[HASHED]
    assert "rekey = true" in failures[HASHED]
    assert len(changes(dest, HASHED)) == 2
    assert read_gdf(dest, HASHED, f"{HASHED}.parquet")["name"].tolist() == ["a", "x"]

    # accepted with rekey: the diff uses the new key for both files
    edited[HASHED]["rekey"] = True
    assert replicate.run(dest, edited, now=NOW + timedelta(days=14), **kwargs) == {}
    row = changes(dest, HASHED)[-1]
    assert row["rekeyed"]
    assert row["hash_columns"] == ["name"]
    assert (row["inserted"], row["deleted"], row["unchanged"]) == (1, 1, 1)

    # left set once the key is logged: a warning, not a rekey
    download.data[HASHED] = gdf([1, 2], ["a", "d"])
    assert replicate.run(dest, edited, now=NOW + timedelta(days=21), **kwargs) == {}
    assert not changes(dest, HASHED)[-1]["rekeyed"]
    assert "rekey is set but the key is unchanged" in caplog.text


def test_failed_log_leaves_mirror_unchanged(dest, download, monkeypatch):
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = gdf([1], ["b"])

    def fail(*args):
        raise OSError("log failed")

    monkeypatch.setattr(replicate, "append_change_log", fail)
    assert "log failed" in run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])[TABLE]
    assert len(changes(dest, TABLE)) == 1
    # the mirror is unchanged
    assert read_gdf(dest, TABLE, f"{TABLE}.parquet")["name"].tolist() == ["a"]


def test_metadata_changed(dest, download):
    download.data = {TABLE: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[TABLE])
    assert changes(dest, TABLE)[0]["metadata_changed"] is None

    # the catalogue record is edited, the records are not
    later = NOW + timedelta(days=7)
    download.metadata[TABLE] = {
        "catalogue": catalogue("Access Only"),
        "columns": {"id": "the id", "name": "the name"},
    }
    assert run(dest, download, now=later, tables=[TABLE]) == {}
    state = manifest_tables(dest)[TABLE]
    assert state["status"] == "metadata"
    assert state["changed"] == later.isoformat()
    record = changes(dest, TABLE)[-1]
    assert record["kind"] == "metadata"
    assert not record["data_changed"]
    assert record["metadata_changed"] == ["columns", "catalogue"]
    assert record["previous_content_hash"] == record["current_content_hash"]
    assert record["inserted"] is None
    # the mirror's footer is the new one
    footer = dest.read_bcdata_metadata(TABLE, f"{TABLE}.parquet")
    assert footer["catalogue"]["license"]["title"] == "Access Only"
    assert dest.read_json(TABLE, "changes.json")["changes"][-1]["metadata_changed"] == [
        "columns",
        "catalogue",
    ]

    # checked again, nothing new
    run(dest, download, now=later + timedelta(days=7), tables=[TABLE])
    assert manifest_tables(dest)[TABLE]["status"] == "unchanged"
    assert len(changes(dest, TABLE)) == 2

    # data and metadata changed together: one changed row naming both
    download.data[TABLE] = gdf([1, 2], ["a", "B"])
    download.metadata[TABLE]["description"] = "edited"
    run(dest, download, now=later + timedelta(days=14), tables=[TABLE])
    record = changes(dest, TABLE)[-1]
    assert record["kind"] == "changed"
    assert record["metadata_changed"] == ["description"]
    assert record["updated_keys"] == [2]


def test_catalogue_unavailable(dest, download):
    download.data = {TABLE: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[TABLE])

    # the catalogue lookup fails: to_parquet writes the file without its metadata
    download.metadata[TABLE] = {"description": None, "columns": {}, "catalogue": None}
    later = NOW + timedelta(days=7)
    assert run(dest, download, now=later, tables=[TABLE]) == {}
    assert manifest_tables(dest)[TABLE]["status"] == "unchanged"
    assert len(changes(dest, TABLE)) == 1

    # the records changed too: fail rather than replace the mirror's metadata
    download.data[TABLE] = gdf([1, 2], ["a", "B"])
    failures = run(dest, download, now=later + timedelta(days=7), tables=[TABLE])
    assert failures[TABLE].startswith("CatalogueMissingError")
    assert len(changes(dest, TABLE)) == 1
    footer = dest.read_bcdata_metadata(TABLE, f"{TABLE}.parquet")
    assert footer["catalogue"]["title"] == "Test table"
    assert read_gdf(dest, TABLE, f"{TABLE}.parquet")["name"].tolist() == ["a", "b"]

    # catalogue back: the change is logged
    del download.metadata[TABLE]
    assert run(dest, download, now=later + timedelta(days=8), tables=[TABLE]) == {}
    assert changes(dest, TABLE)[-1]["updated_keys"] == [2]


def test_metadata_change_checks_key(dest, download):
    # a metadata row records the key too, so a key edit still needs rekey
    download.data = {HASHED: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[HASHED])
    download.data[HASHED] = gdf([1, 2], ["a", "x"])
    run(dest, download, now=NOW + timedelta(days=7), tables=[HASHED])
    download.metadata[HASHED] = {"description": "edited"}
    edited = {HASHED: {**CONFIG[HASHED], "hash_columns": ["name"]}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA, "tables": [HASHED]}
    failures = replicate.run(dest, edited, now=NOW + timedelta(days=14), **kwargs)
    assert "RekeyError" in failures[HASHED]
    assert len(changes(dest, HASHED)) == 2


def test_key_change_before_keys_logged(dest, download):
    # a key change with only the initial row logged (no keys) needs no rekey
    download.data = {HASHED: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[HASHED])
    edited = {HASHED: {**CONFIG[HASHED], "hash_columns": ["name"]}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA, "tables": [HASHED]}
    download.data[HASHED] = gdf([1, 2], ["a", "c"])
    assert replicate.run(dest, edited, now=NOW + timedelta(days=7), **kwargs) == {}
    row = changes(dest, HASHED)[-1]
    assert not row["rekeyed"]
    assert (row["key_column"], row["hash_columns"]) == (replicate.VALUE_KEY, ["name"])
    assert (row["inserted_keys"], row["deleted_keys"]) == (['["c"]'], ['["b"]'])


def test_value_keys(dest, download):
    # a key generated from attribute columns is logged as readable values: a JSON array
    # of the key columns, the same as DuckDB's json_array()
    table = "whse_test.values"
    config = {table: {"schedule": "weekly", "hash_columns": ["id", "name"]}}
    kwargs = {"download": download, "table_metadata": {table: {}}, "tables": [table]}
    download.data = {table: gdf([1, 2, 3], ["a", "b", "c"], values=[1.0, 2.0, 3.0])}
    assert replicate.run(dest, config, now=NOW, **kwargs) == {}
    download.data[table] = gdf([1, 2, 4], ["a", "b", 'd "q"'], values=[1.0, 2.5, 4.0])
    assert replicate.run(dest, config, now=NOW + timedelta(days=7), **kwargs) == {}
    row = changes(dest, table)[-1]
    assert row["key_column"] == replicate.VALUE_KEY
    assert row["updated_keys"] == ['[2,"b"]']
    assert row["deleted_keys"] == ['[3,"c"]']
    assert row["inserted_keys"] == ['[4,"d \\"q\\""]']
    with duckdb.connect() as con:
        assert (
            con.sql("SELECT json_array(4, 'd \"q\"')").fetchall()[0][0] == (row["inserted_keys"][0])
        )


def test_key_values():
    # the same JSON whatever type bcdata inferred for a numeric column, and dates as ISO
    import datetime

    ints = pd.Series([1, 2, None], dtype="Int64")
    floats = pd.Series([1.0, 2.0, None])
    assert replicate._key_values(ints) == replicate._key_values(floats) == [1, 2, None]
    assert replicate._key_values(pd.Series([2.5])) == [2.5]
    dates = pd.Series([datetime.date(2026, 12, 1), None], dtype=object)
    assert replicate._key_values(dates) == ["2026-12-01", None]
    df = gdf([1, 1], ["a", "a"])
    with pytest.raises(ValueError, match="repeat the key values"):
        replicate.add_value_key(df, ["id", "name"], allow_duplicates=False)
    keys = replicate.add_value_key(df, ["id", "name"], allow_duplicates=True)[replicate.VALUE_KEY]
    assert keys.tolist() == ['[1,"a"]', '[1,"a"]']


def test_hash_changed_data_unchanged(dest, download):
    # eg a bcdata upgrade changes how files are written: every hash changes once
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    data = dest.read_bytes(TABLE, f"{TABLE}.parquet")
    t = pq.read_table(io.BytesIO(data))
    meta = pq.read_metadata(io.BytesIO(data)).metadata
    bcdata_meta = json.loads(meta[b"bcdata"])
    bcdata_meta["content_hash"] = "sha256:" + "f" * 64
    buf = io.BytesIO()
    pq.write_table(t.replace_schema_metadata({**meta, b"bcdata": json.dumps(bcdata_meta)}), buf)
    obstore.put(dest.store, f"{TABLE}/{TABLE}.parquet", buf.getvalue())
    run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    record = changes(dest, TABLE)[-1]
    assert record["kind"] == "changed"
    assert not record["data_changed"]


def test_destination_footer_only(dest):
    # the footer is read with range requests, not a download of the whole file
    buf = io.BytesIO()
    pq.write_table(
        pyarrow.table({"a": range(1000)}).replace_schema_metadata({"bcdata": '{"x": 1}'}), buf
    )
    obstore.put(dest.store, "t.parquet", buf.getvalue())
    assert dest.read_bcdata_metadata("t.parquet") == {"x": 1}
    assert dest.read_bcdata_metadata("missing.parquet") is None
    # not parquet, shorter than the footer, and a footer longer than the file
    for data in (b"not a parquet file", b"PAR1", b"PAR1" + (999).to_bytes(4, "little") + b"PAR1"):
        obstore.put(dest.store, "not.parquet", data)
        with pytest.raises(ValueError, match="not a parquet file"):
            dest.read_bcdata_metadata("not.parquet")


# ---- validation ----


class FakeWFS:
    """list_tables and _get_schemas of bcdata.wfs.BCWFS (uppercase names)"""

    def __init__(self, schemas):
        self.schemas = schemas

    def list_tables(self):
        return list(self.schemas)

    def _get_schemas(self, tables):
        return {t: self.schemas[t] for t in tables}


VALIDATE_WFS = FakeWFS(
    {
        TABLE.upper(): {"properties": {"ID": {}, "NAME": {}}},
        HASHED.upper(): {"properties": {"ID": {}, "NAME": {}}},
    }
)


def test_find_config_problems_valid():
    toml = (
        f'["{TABLE}"]\nschedule = "weekly"\n'
        f'["{HASHED}"]\nschedule = "weekly"\nhash_columns = ["name", "geometry"]\n'
        'exclude_columns = ["id"]'
    )
    problems = replicate.find_config_problems(toml, TABLE_METADATA, VALIDATE_WFS)
    assert problems == []


def test_find_config_problems():
    toml = (
        f'["{HASHED}"]\nschedule = "weekly"\nhash_columns = ["name", "missing"]\n'
        'exclude_columns = ["gone"]\n'
        '["whse_test.removed"]\nschedule = "weekly"'
    )
    metadata = {**TABLE_METADATA, "whse_test.removed": {"primary_key": "id"}}
    problems = replicate.find_config_problems(toml, metadata, VALIDATE_WFS)
    assert problems == [
        (HASHED, "hash_columns `missing` not found in table"),
        (HASHED, "exclude_columns `gone` not found in table"),
        ("whse_test.removed", "table not available via WFS"),
    ]


def test_find_config_problems_invalid_config():
    toml = f'["{TABLE}"]\nschedule = "hourly"'
    problems = replicate.find_config_problems(toml, TABLE_METADATA, VALIDATE_WFS)
    assert len(problems) == 1
    assert problems[0][0] == "replication.toml"
    assert "schedule must be one of" in problems[0][1]


def test_write_problems_report(tmp_path):
    path = tmp_path / "report.md"
    replicate.write_problems_report([(TABLE, "table not available via WFS")], path)
    text = path.read_text()
    assert "1 problem(s)" in text
    assert f"| `{TABLE}` | table not available via WFS |" in text


# ---- manifest ----


def test_content_types(download):
    # a local folder has no content types; an object store gets them
    dest = replicate.Destination("memory://mirror", store=obstore.store.MemoryStore())
    download.data = {TABLE: gdf([1, 2, 3], ["a", "b", "c"])}
    run(dest, download, tables=[TABLE])
    for path, content_type in [
        ("manifest.json", "application/json"),
        (f"{TABLE}/changes.json", "application/json"),
        (f"{TABLE}/changes.parquet", "application/vnd.apache.parquet"),
        (f"{TABLE}/{TABLE}.parquet", "application/vnd.apache.parquet"),
    ]:
        attributes = obstore.get(dest.store, path).attributes
        assert attributes["Content-Type"] == content_type, path


def test_manifest(dest, download):
    download.data = {TABLE: gdf([1, 2, 3], ["a", "b", "c"]), HASHED: gdf([1], ["a"])}
    run(dest, download)
    manifest = dest.read_json("manifest.json")
    assert manifest["manifest_version"] == replicate.MANIFEST_VERSION
    assert manifest["updated"] == NOW.isoformat()
    assert list(manifest["tables"]) == sorted([TABLE, HASHED])
    entry = manifest["tables"][TABLE]
    # paths are relative to the manifest
    assert entry["path"] == f"{TABLE}/{TABLE}.parquet"
    assert entry["changes"] == f"{TABLE}/changes.json"
    assert dest.exists(*entry["path"].split("/"))
    head = obstore.head(dest.store, entry["path"])
    assert entry["size"] == head["size"]
    assert entry["etag"] == head["e_tag"]
    assert dest.exists(*entry["changes"].split("/"))
    footer = dest.read_bcdata_metadata(TABLE, f"{TABLE}.parquet")
    assert entry["content_hash"] == footer["content_hash"]
    assert entry["downloaded"] == footer["downloaded"]
    assert entry["feature_count"] == 3
    assert entry["title"] == "Test table"
    assert entry["license"] == {"title": "OGL-BC", "url": None}
    assert entry["geometry_types"] == ["Point"]
    assert entry["bbox"] == [1000001.0, 1000000.0, 1000003.0, 1000000.0]
    # the replication state, grouped and last
    assert list(entry)[-1] == "replication"
    assert entry["replication"] == {
        "replicated": True,
        "status": "initial",
        "checked": NOW.isoformat(),
        "changed": NOW.isoformat(),
    }
    assert not set(replicate.STATE_FIELDS) & set(entry)


def test_manifest_unchanged_keeps_file_fields(dest, download):
    download.data = {TABLE: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[TABLE])
    first = manifest_tables(dest)[TABLE]
    # same records, downloaded later: the mirror file isn't replaced, so its fields
    # (eg downloaded) stay those of the file in the mirror
    download.downloaded = (NOW + timedelta(days=7)).isoformat()
    later = NOW + timedelta(days=7)
    run(dest, download, now=later, tables=[TABLE])
    entry = manifest_tables(dest)[TABLE]
    assert entry["status"] == "unchanged"
    assert entry["checked"] == later.isoformat()
    assert entry["changed"] == first["changed"]
    assert entry["downloaded"] == first["downloaded"]
    assert entry["etag"] == first["etag"]


def test_manifest_retired_table(dest, download):
    download.data = {TABLE: gdf([1], ["a"]), HASHED: gdf([1], ["a"])}
    run(dest, download)
    # HASHED is removed from replication.toml: still listed, marked not replicated
    config = {TABLE: CONFIG[TABLE]}
    replicate.run(
        dest, config, download=download, table_metadata=TABLE_METADATA, now=NOW + timedelta(days=1)
    )
    tables = manifest_tables(dest)
    assert tables[HASHED]["replicated"] is False
    assert tables[HASHED]["path"] == f"{HASHED}/{HASHED}.parquet"
    assert tables[TABLE]["replicated"] is True
    # added back
    run(dest, download, now=NOW + timedelta(days=7))
    assert manifest_tables(dest)[HASHED]["replicated"] is True


def test_manifest_version_mismatch(dest):
    dest.write_json({"manifest_version": 99, "tables": {}}, "manifest.json")
    with pytest.raises(ValueError, match="manifest_version 99"):
        replicate.run(dest, CONFIG, table_metadata=TABLE_METADATA, now=NOW)


def test_change_log_compression(dest, download):
    # the change log is zstd, like the mirror files
    download.data = {TABLE: gdf([1, 2, 3], ["a", "b", "c"])}
    run(dest, download)
    download.data[TABLE] = gdf([1, 2, 4], ["a", "B", "d"])
    run(dest, download, now=NOW + timedelta(days=14))
    meta = pq.read_metadata(io.BytesIO(dest.read_bytes(TABLE, "changes.parquet")))
    assert meta.row_group(0).column(0).compression == "ZSTD"


# ---- failed runs ----


def fail_mirror_upload(dest, monkeypatch):
    """Make uploads of mirror files fail (the change log still uploads)"""
    upload = dest.upload

    def failing(local_path, *parts):
        if parts[-1] == f"{parts[0]}.parquet":
            raise OSError("mirror upload failed")
        return upload(local_path, *parts)

    monkeypatch.setattr(dest, "upload", failing)


def test_failed_mirror_upload_logged_once(dest, download, monkeypatch):
    download.data = {TABLE: gdf([1, 2], ["a", "b"])}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = gdf([1, 2], ["a", "B"])
    download.downloaded = (NOW + timedelta(days=7)).isoformat()
    with monkeypatch.context() as m:
        fail_mirror_upload(dest, m)
        failures = run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    assert "mirror upload failed" in failures[TABLE]
    # the change is logged, the mirror file is the old one
    assert len(changes(dest, TABLE)) == 2

    # the next run drops the unpublished row, and logs the change once
    later = NOW + timedelta(days=8)
    download.downloaded = later.isoformat()
    assert run(dest, download, now=later, tables=[TABLE]) == {}
    rows = changes(dest, TABLE)
    assert [r["kind"] for r in rows] == ["initial", "changed"]
    assert rows[-1]["checked"] == later
    assert rows[-1]["updated_keys"] == [2]
    assert [c["kind"] for c in dest.read_json(TABLE, "changes.json")["changes"]] == [
        "initial",
        "changed",
    ]
    assert read_gdf(dest, TABLE, f"{TABLE}.parquet")["name"].tolist() == ["a", "B"]
    # and the run after that finds it published
    assert run(dest, download, now=NOW + timedelta(days=15), tables=[TABLE]) == {}
    assert len(changes(dest, TABLE)) == 2
    assert manifest_tables(dest)[TABLE]["status"] == "unchanged"


def test_failed_initial_upload_logged_once(dest, download, monkeypatch):
    download.data = {TABLE: gdf([1], ["a"])}
    with monkeypatch.context() as m:
        fail_mirror_upload(dest, m)
        assert TABLE in run(dest, download, tables=[TABLE])
    assert not dest.exists(TABLE, f"{TABLE}.parquet")
    later = NOW + timedelta(days=1)
    download.downloaded = later.isoformat()
    assert run(dest, download, now=later, tables=[TABLE]) == {}
    rows = changes(dest, TABLE)
    assert [(r["kind"], r["checked"]) for r in rows] == [("initial", later)]


def test_failed_upload_then_reverted(dest, download, monkeypatch):
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    download.data[TABLE] = gdf([1], ["b"])
    download.downloaded = (NOW + timedelta(days=7)).isoformat()
    with monkeypatch.context() as m:
        fail_mirror_upload(dest, m)
        assert TABLE in run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    # back to what the mirror has: the logged change never reached the mirror
    download.data[TABLE] = gdf([1], ["a"])
    download.downloaded = (NOW + timedelta(days=8)).isoformat()
    assert run(dest, download, now=NOW + timedelta(days=8), tables=[TABLE]) == {}
    assert [r["kind"] for r in changes(dest, TABLE)] == ["initial"]
    assert [c["kind"] for c in dest.read_json(TABLE, "changes.json")["changes"]] == ["initial"]
    assert manifest_tables(dest)[TABLE]["status"] == "unchanged"


def test_change_log_without_last_change(dest, download):
    # a change log written before the footer recorded its last change (eg by
    # bcdata_py) is taken as published
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    log_table = read_table(dest, TABLE, "changes.parquet").replace_schema_metadata({})
    buf = io.BytesIO()
    pq.write_table(log_table, buf)
    dest.put(buf.getvalue(), TABLE, "changes.parquet")
    download.data[TABLE] = gdf([1], ["b"])
    assert run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE]) == {}
    assert [r["kind"] for r in changes(dest, TABLE)] == ["initial", "changed"]


def test_manifest_catches_up_with_mirror(dest, download, monkeypatch):
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    stale = dest.read_json("manifest.json")
    # a run replaces the mirror file, but fails to record it in the manifest
    download.data[TABLE] = gdf([1], ["b"])
    download.downloaded = (NOW + timedelta(days=7)).isoformat()
    run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE])
    dest.write_json(stale, "manifest.json", sort_keys=False)
    # the next check (unchanged) refreshes the file fields
    run(dest, download, now=NOW + timedelta(days=14), tables=[TABLE])
    entry = manifest_tables(dest)[TABLE]
    head = obstore.head(dest.store, entry["path"])
    footer = dest.read_bcdata_metadata(TABLE, f"{TABLE}.parquet")
    assert entry["status"] == "unchanged"
    assert (entry["size"], entry["etag"]) == (head["size"], head["e_tag"])
    assert entry["content_hash"] == footer["content_hash"]
    assert entry["downloaded"] == download.downloaded


def test_count_duplicates_nulls(tmp_path):
    path = tmp_path / "t.parquet"
    pq.write_table(pyarrow.table({"a": ["x", None, "y"], "b": [1, 1, None]}), path)
    assert replicate.count_duplicates(path, ["a"]) == 0
    assert replicate.count_duplicates(path, ["b"]) == 1
    assert replicate.count_duplicates(path, ["a", "b"]) == 0
    pq.write_table(pyarrow.table({"a": ["x", None, None]}), path)
    assert replicate.count_duplicates(path, ["a"]) == 1


def test_manifest_schema():
    from conftest import check_manifest

    def manifest(entry):
        return {
            "manifest_version": replicate.MANIFEST_VERSION,
            "updated": NOW.isoformat(),
            "tables": {TABLE: entry},
        }

    # a table whose checks have all failed
    failed = {"time": NOW.isoformat(), "error": "x"}
    check_manifest(manifest({"replication": {"replicated": True, "last_failure": failed}}))
    for bad in (
        {},  # no replication
        {"replication": {"replicated": True}, "path": "x"},  # path without the file fields
        {"replication": {"replicated": True, "status": "gone", "checked": NOW.isoformat()}},
        {"replication": {"replicated": True}, "status": "unchanged"},  # state not grouped
    ):
        with pytest.raises(AssertionError, match="doesn't match its schema"):
            check_manifest(manifest(bad))


def test_runs_dont_publish_layout(dest, download):
    # the schema files and the grid are written by publish_layout.py, not by runs
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    assert dest.list(*replicate.SCHEMA_DIR) == []
    assert not dest.exists("tiles.parquet")


def test_publish_layout(dest):
    # the schema files and the grid, each written only if it changed
    import publish_layout

    schemas = sorted(p.name for p in replicate.SCHEMA_PATH.glob("*.json"))
    written = publish_layout.publish(dest)
    assert written == [f"schema/v0/{name}" for name in schemas] + ["tiles.parquet"]
    assert dest.read_bytes("tiles.parquet") == tiles.grid()
    for name in schemas:
        path = replicate.SCHEMA_PATH / name
        assert dest.read_bytes(*replicate.SCHEMA_DIR, name) == path.read_bytes()
    assert publish_layout.publish(dest) == []
    dest.put(b"old", *replicate.SCHEMA_DIR, "layout.json")
    assert publish_layout.publish(dest) == ["schema/v0/layout.json"]


def test_publish_layout_other_version(dest):
    # a destination with a manifest of another version gets nothing
    import publish_layout

    dest.write_json({"manifest_version": 99, "tables": {}}, replicate.MANIFEST)
    with pytest.raises(ValueError, match="manifest_version 99"):
        publish_layout.publish(dest)
    assert not dest.exists("tiles.parquet")
    assert not dest.exists(*replicate.SCHEMA_DIR, "layout.json")


def test_layout():
    from conftest import LAYOUT, check_path

    paths = [f["path"] for f in LAYOUT["files"]]
    assert len(paths) == len(set(paths))
    assert all(f["description"] and f["format"] in ("json", "parquet") for f in LAYOUT["files"])
    # the files of this folder are listed, and the schemas named are in it
    folder = "/".join(replicate.SCHEMA_DIR)
    listed = {p.removeprefix(folder + "/") for p in paths if p.startswith(folder + "/")}
    assert listed == {p.name for p in replicate.SCHEMA_PATH.iterdir()}
    for f in LAYOUT["files"]:
        # this folder's schemas by name; the data files' footer is bcdata's
        if "schema" in f and not f["schema"].startswith("https://"):
            assert (replicate.SCHEMA_PATH / f["schema"].split("#")[0]).exists()
    check_path("whse_fish.pscis_assessment_svw/whse_fish.pscis_assessment_svw.parquet")
    check_path(
        "whse_basemapping.fwa_stream_networks_sp/whse_basemapping.fwa_stream_networks_sp/BULK.parquet"
    )
    for bad in (
        "whse_fish.a/whse_fish.b.parquet",  # the table's name twice
        "whse_fish.a/other.parquet",
        "changes.schema.json",  # the schemas are in schema/v0/
    ):
        with pytest.raises(AssertionError, match="isn't in layout.json"):
            check_path(bad)


def test_written_paths_are_checked(dest):
    # the conftest fixture checks the path of every file written to a mirror
    with pytest.raises(AssertionError, match="isn't in layout.json"):
        dest.put(b"{}", "stray.json")


def test_footers_are_checked(dest, tmp_path):
    # the conftest fixture checks every data file's footer against bcdata's schema
    path = tmp_path / "t.parquet"
    pq.write_table(pyarrow.table({"a": [1]}).replace_schema_metadata({"bcdata": "{}"}), path)
    with pytest.raises(AssertionError, match="footer doesn't match its schema"):
        dest.upload(path, TABLE, f"{TABLE}.parquet")


def test_changes_schema_matches_change_log():
    # schema/v0/changes.schema.json, kept by hand, describes change_log_schema: the
    # same columns in the same order, each with its arrow type. "key" stands for the
    # key's type
    schema = json.loads(replicate.CHANGES_SCHEMA_PATH.read_text())
    change = schema["$defs"]["change"]
    log_schema = replicate.change_log_schema(pyarrow.int64())
    assert list(change["properties"]) == log_schema.names
    for field in log_schema:
        arrow_type = change["properties"][field.name]["x-arrow-type"].replace("key", "int64")
        assert arrow_type == str(field.type), field.name
    # changes.json: every column but the per-record ones
    per_record = list(schema["properties"]["changes"]["items"]["properties"])
    assert per_record == list(replicate.PER_RECORD_COLUMNS)
    assert change["required"] == [c for c in log_schema.names if c not in per_record]


def test_change_log_written_is_checked(dest, download, tmp_path):
    # the conftest fixture checks every changes.parquet the script uploads
    from conftest import check_change_log

    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    log_table = read_table(dest, TABLE, "changes.parquet")
    path = tmp_path / "changes.parquet"
    pq.write_table(log_table, path)
    check_change_log(path)
    for bad in (
        log_table.drop_columns(["rekeyed"]),
        log_table.set_column(0, "checked", pyarrow.array(["x"])),
    ):
        pq.write_table(bad, path)
        with pytest.raises(AssertionError, match="change log's schema"):
            check_change_log(path)


def test_changes_written_are_checked(dest, download):
    # the conftest fixture checks every changes.json the script writes
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    summary = dest.read_json(TABLE, "changes.json")
    summary["changes"][0]["kind"] = "unexpected"
    with pytest.raises(AssertionError, match="unexpected"):
        dest.write_json(summary, TABLE, "changes.json")


def test_manifest_written_is_checked(dest, download):
    # the conftest fixture checks every manifest the script writes
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    manifest = dest.read_json("manifest.json")
    manifest["tables"][TABLE]["unexpected"] = 1
    with pytest.raises(AssertionError, match="unexpected"):
        dest.write_json(manifest, "manifest.json")


def test_empty_change_log(dest, download, tmp_path):
    # a log whose rows were all dropped: its footer describes no file. It must not
    # be taken for an unpublished change (there is no row to drop)
    download.data = {TABLE: gdf([1], ["a"])}
    run(dest, download, tables=[TABLE])
    log_path = tmp_path / "log.parquet"
    dest.download(log_path, *replicate.change_log_parts(TABLE))
    empty = pq.read_table(log_path).slice(0, 0)
    replicate.write_change_log(empty, log_path)
    dest.upload(log_path, *replicate.change_log_parts(TABLE))
    assert run(dest, download, now=NOW + timedelta(days=7), tables=[TABLE]) == {}
    download.data = {TABLE: gdf([1, 2], ["a", "b"])}
    assert run(dest, download, now=NOW + timedelta(days=14), tables=[TABLE]) == {}
    assert [r["kind"] for r in changes(dest, TABLE)] == ["changed"]


# ---- translations (translate.py) ----

# sorts the comma-separated values of name
SORT_NAMES = (
    "SELECT * REPLACE (array_to_string(list_sort(string_split(name, ',')), ',') AS name) "
    "FROM source"
)


@pytest.fixture
def translations(tmp_path, monkeypatch):
    """A translate folder for the tests' tables: {table: sql} to write"""
    folder = tmp_path / "translations"
    folder.mkdir()
    monkeypatch.setattr(replicate.translate, "TRANSLATE_DIR", folder)

    def write(table, sql):
        (folder / f"{table}.sql").write_text(sql)

    return write


def test_translation(dest, download, translations):
    # the values are normalized before they're compared and published: a source that
    # only reorders them is unchanged
    translations(HASHED, SORT_NAMES)
    config = {HASHED: {"schedule": "weekly", "hash_columns": ["name"], "translate": True}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA}
    # two records at the same place: sorted by the translated key ("a,z" before "m"),
    # not the source's ("m" before "z,a")
    same_place = [Point(1000000, 1000000)] * 2 + [Point(1500000, 1500000)]
    download.data = {HASHED: gdf([1, 2, 3], ["m", "z,a", "c,b"], geoms=same_place)}
    replicate.run(dest, config, now=NOW, **kwargs)
    published = read_table(dest, *replicate.mirror_parts(HASHED))
    assert published.column("name").to_pylist() == ["a,z", "m", "b,c"]
    meta = replicate.read_bcdata_metadata(
        pq.read_metadata(io.BytesIO(dest.read_bytes(*replicate.mirror_parts(HASHED))))
    )
    translation_hash = "sha256:" + hashlib.sha256(SORT_NAMES.encode()).hexdigest()
    assert meta["translation"] == f"translations/{HASHED}.sql"
    assert meta["translation_hash"] == translation_hash
    entry = manifest_tables(dest)[HASHED]
    assert (entry["translation"], entry["translation_hash"]) == (
        meta["translation"],
        translation_hash,
    )
    assert entry["content_hash"] == meta["content_hash"]
    first = changes(dest, HASHED)[-1]
    assert (first["kind"], first["current_translation_hash"]) == ("initial", translation_hash)

    # reordered at the source: unchanged
    download.data[HASHED] = gdf([1, 2, 3], ["m", "a,z", "b,c"], geoms=same_place)
    replicate.run(dest, config, now=NOW + timedelta(days=7), **kwargs)
    assert manifest_tables(dest)[HASHED]["replication"]["status"] == "unchanged"
    assert len(changes(dest, HASHED)) == 1

    # a value changed: logged, with the translation that normalized both files
    download.data[HASHED] = gdf([1, 2, 3], ["m", "a,z", "b,d"], geoms=same_place)
    replicate.run(dest, config, now=NOW + timedelta(days=14), **kwargs)
    last = changes(dest, HASHED)[-1]
    assert (last["kind"], last["inserted"], last["deleted"]) == ("changed", 1, 1)
    assert last["previous_translation_hash"] == last["current_translation_hash"] == translation_hash


def test_translation_edited(dest, download, translations):
    # a translation edited without changing the data (eg its comments): unchanged.
    # The file isn't replaced, so its footer keeps naming the version that wrote it
    translations(HASHED, SORT_NAMES)
    config = {HASHED: {"schedule": "weekly", "hash_columns": ["name"], "translate": True}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA}
    download.data = {HASHED: gdf([1, 2], ["b,a", "c"])}
    replicate.run(dest, config, now=NOW, **kwargs)
    edited = "-- sort the names\n" + SORT_NAMES
    translations(HASHED, edited)
    replicate.run(dest, config, now=NOW + timedelta(days=7), **kwargs)
    assert manifest_tables(dest)[HASHED]["replication"]["status"] == "unchanged"
    assert len(changes(dest, HASHED)) == 1
    original = "sha256:" + hashlib.sha256(SORT_NAMES.encode()).hexdigest()
    assert manifest_tables(dest)[HASHED]["translation_hash"] == original
    # an edit that changes the data: logged, naming both versions
    translations(HASHED, SORT_NAMES.replace("list_sort", "list_reverse_sort"))
    replicate.run(dest, config, now=NOW + timedelta(days=14), **kwargs)
    last = changes(dest, HASHED)[-1]
    assert last["kind"] == "changed"
    assert last["previous_translation_hash"] == original
    assert last["current_translation_hash"] != original


def test_translation_added(dest, download, translations):
    # translating a table already mirrored: the values it changes are logged once
    config = {HASHED: {"schedule": "weekly", "hash_columns": ["name"]}}
    kwargs = {"download": download, "table_metadata": TABLE_METADATA}
    download.data = {HASHED: gdf([1, 2], ["b,a", "c"])}
    replicate.run(dest, config, now=NOW, **kwargs)
    translations(HASHED, SORT_NAMES)
    config[HASHED]["translate"] = True
    replicate.run(dest, config, now=NOW + timedelta(days=7), **kwargs)
    last = changes(dest, HASHED)[-1]
    assert (last["kind"], last["inserted"], last["deleted"], last["unchanged"]) == (
        "changed",
        1,
        1,
        1,
    )
    assert last["previous_translation_hash"] is None
    assert last["current_translation_hash"] is not None


def test_translation_fails_table(dest, download, translations):
    # a translation that drops rows fails the table: nothing is published
    translations(HASHED, "SELECT * FROM source WHERE name != 'c'")
    config = {HASHED: {"schedule": "weekly", "hash_columns": ["name"], "translate": True}}
    download.data = {HASHED: gdf([1, 2], ["b", "c"])}
    failures = replicate.run(
        dest, config, now=NOW, download=download, table_metadata=TABLE_METADATA
    )
    assert "rows dropped" in str(failures[HASHED])
    assert not dest.exists(*replicate.mirror_parts(HASHED))


def test_source_state_translation(translations):
    # an edited translation rewrites a file source's files: its hash is part of the
    # options source_checked records
    translations("whse_test.source", SORT_NAMES)
    fields = {"source": "https://example.com/a.zip", "translate": True}
    state = replicate.source_state("whse_test.source", fields, {"etag": '"1"'})
    assert state["options"]["translation_hash"].startswith("sha256:")
    # untranslated tables record the options as before
    assert (
        "translation_hash"
        not in replicate.source_state("t", {"source": "x"}, {"etag": '"1"'})["options"]
    )
