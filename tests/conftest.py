"""Every manifest.json, changes.json and changes.parquet the tests write is checked
against its schema: the JSON Schemas in schemas/, and for changes.parquet also its arrow
schema (replicate.change_log_schema)"""

import json
from datetime import datetime

import jsonschema
import pyarrow.parquet as pq
import pytest

import replicate


def validator(path):
    return jsonschema.Draft202012Validator(
        json.loads(path.read_text()), format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER
    )


VALIDATORS = {
    "manifest.json": validator(replicate.MANIFEST_SCHEMA_PATH),
    "changes.json": validator(replicate.CHANGES_SCHEMA_PATH),
}
_changes = json.loads(replicate.CHANGES_SCHEMA_PATH.read_text())
# a changes.parquet row, as JSON
VALIDATORS["changes.parquet"] = jsonschema.Draft202012Validator(
    {"$defs": _changes["$defs"], "$ref": "#/$defs/change"},
    format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER,
)


def check(name, data):
    """Raise AssertionError if data doesn't match the schema of name (manifest.json or
    changes.json)"""
    errors = sorted(VALIDATORS[name].iter_errors(data), key=lambda e: list(e.absolute_path))
    if errors:
        raise AssertionError(
            f"{name} doesn't match its schema:\n"
            + "\n".join(f"  {list(e.absolute_path)}: {e.message}" for e in errors)
        )


def check_manifest(manifest):
    check("manifest.json", manifest)


def check_change_log(path):
    """Raise AssertionError if a changes.parquet doesn't have the change log's arrow
    schema (for its key type), or a row doesn't match changes.schema.json"""
    schema = pq.read_schema(path)
    expected = replicate.change_log_schema(schema.field("inserted_keys").type.value_type)
    if not schema.remove_metadata().equals(expected, check_metadata=True):
        raise AssertionError(
            f"changes.parquet doesn't have the change log's schema:\n{schema}\n"
            f"expected:\n{expected}"
        )
    for row in pq.read_table(path).to_pylist():
        row = {k: v.isoformat() if isinstance(v, datetime) else v for k, v in row.items()}
        if row["columns_retyped"] is not None:
            row["columns_retyped"] = json.loads(row["columns_retyped"])
        check("changes.parquet", row)


@pytest.fixture(autouse=True)
def files_checked(monkeypatch):
    original = replicate.Destination.write_json

    def write_json(self, data, *parts, **kwargs):
        if parts == (replicate.MANIFEST,):
            # a manifest of another version is written only to test refusing it
            if data.get("manifest_version") == replicate.MANIFEST_VERSION:
                check("manifest.json", data)
        elif parts[-1:] == ("changes.json",):
            check("changes.json", data)
        return original(self, data, *parts, **kwargs)

    monkeypatch.setattr(replicate.Destination, "write_json", write_json)
    original_upload = replicate.Destination.upload

    def upload(self, local_path, *parts):
        if parts[-1:] == ("changes.parquet",):
            check_change_log(local_path)
        return original_upload(self, local_path, *parts)

    monkeypatch.setattr(replicate.Destination, "upload", upload)
