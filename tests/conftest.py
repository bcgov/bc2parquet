"""Every manifest.json the tests write is checked against schemas/manifest.schema.json"""

import json
from pathlib import Path

import jsonschema
import pytest

import replicate

SCHEMA = json.loads(
    (Path(__file__).resolve().parent.parent / "schemas" / "manifest.schema.json").read_text()
)
VALIDATOR = jsonschema.Draft202012Validator(
    SCHEMA, format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER
)


def check_manifest(manifest):
    errors = sorted(VALIDATOR.iter_errors(manifest), key=lambda e: list(e.absolute_path))
    if errors:
        raise AssertionError(
            "manifest.json doesn't match its schema:\n"
            + "\n".join(f"  {list(e.absolute_path)}: {e.message}" for e in errors)
        )


@pytest.fixture(autouse=True)
def manifest_checked(monkeypatch):
    original = replicate.Destination.write_json

    def write_json(self, data, *parts, **kwargs):
        if (
            parts == (replicate.MANIFEST,)
            and data.get("manifest_version") == replicate.MANIFEST_VERSION
        ):
            check_manifest(data)
        return original(self, data, *parts, **kwargs)

    monkeypatch.setattr(replicate.Destination, "write_json", write_json)
