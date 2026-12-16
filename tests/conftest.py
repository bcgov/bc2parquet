"""Every file the tests write to a mirror is checked against schema/v0/: its path against
layout.json, and manifest.json, changes.json and changes.parquet against their schemas
(for changes.parquet, also its arrow schema, replicate.change_log_schema). Each data
file's footer is checked against bcdata's footer.schema.json"""

import importlib.resources
import json
import re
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
    # a data file's footer (the "bcdata" key), as bcdata describes it
    "footer": validator(importlib.resources.files("bcdata") / "schemas" / "footer.schema.json"),
}
_changes = json.loads(replicate.CHANGES_SCHEMA_PATH.read_text())
# a changes.parquet row, as JSON
VALIDATORS["changes.parquet"] = jsonschema.Draft202012Validator(
    {"$defs": _changes["$defs"], "$ref": "#/$defs/change"},
    format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER,
)


def check(name, data):
    """Raise AssertionError if data doesn't match the schema of name (a key of
    VALIDATORS)"""
    errors = sorted(VALIDATORS[name].iter_errors(data), key=lambda e: list(e.absolute_path))
    if errors:
        raise AssertionError(
            f"{name} doesn't match its schema:\n"
            + "\n".join(f"  {list(e.absolute_path)}: {e.message}" for e in errors)
        )


def _path_pattern(template):
    """A regular expression matching the paths of a layout.json path template. A
    placeholder used twice has the same value in both places"""
    pattern, seen = "", set()
    for part in re.split(r"(\{\w+\})", template):
        name = part[1:-1] if re.fullmatch(r"\{\w+\}", part) else None
        if name is None:
            pattern += re.escape(part)
        elif name in seen:
            pattern += f"(?P={name})"
        else:
            seen.add(name)
            value = "[a-z0-9_.]+" if name == "table" else "[^/]+"
            pattern += f"(?P<{name}>{value})"
    return re.compile(pattern)


LAYOUT = json.loads(replicate.LAYOUT_PATH.read_text())
PATH_PATTERNS = [_path_pattern(f["path"]) for f in LAYOUT["files"]]


def check_path(key):
    """Raise AssertionError if a mirror path isn't in layout.json"""
    if not any(p.fullmatch(key) for p in PATH_PATTERNS):
        raise AssertionError(f"{key} isn't in layout.json")


def check_manifest(manifest):
    check("manifest.json", manifest)


def check_change_log(path):
    """Raise AssertionError if a changes.parquet doesn't have the change log's arrow
    schema (for its key type), or a row doesn't match changes.schema.json"""
    schema = pq.read_schema(path)
    expected = replicate.change_log_schema(schema.field("inserted_keys").type.value_type)
    if not schema.remove_metadata().equals(expected):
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
    original_put = replicate.Destination.put

    def put(self, data, *parts):
        check_path(self.key(*parts))
        return original_put(self, data, *parts)

    monkeypatch.setattr(replicate.Destination, "put", put)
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
        elif parts[-1].endswith(".parquet"):  # a data file, or a partition
            check("footer", replicate.read_bcdata_metadata(local_path))
        return original_upload(self, local_path, *parts)

    monkeypatch.setattr(replicate.Destination, "upload", upload)
