"""The shared object-key vectors (`libs/test-vectors/storage-key-check.json`) through the data-readiness text-object check. The Java
`ObjectKeys.check` of legacy-integration runs the same file (`ObjectKeyVectorsTest`): both refuse the same invalid keys (an empty, `.`,
or `..` segment, a backslash, a control character, more than 1024 characters, the bare prefix, another tenant's or role's prefix) and
accept the same valid ones. The one difference that remains on purpose, `pythonStricter`, is a key under `<tenantId>/<role>/` but outside
`documents/`: the Java check accepts it (Property 33), this adapter reads documents only and refuses it."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.data_readiness.storage import LayoutResolver, StorageRefused

FILE = Path(__file__).resolve().parents[3] / "libs" / "test-vectors" / "storage-key-check.json"
VECTORS = json.loads(FILE.read_text(encoding="utf-8"))
TENANT, ENV = VECTORS["tenantId"], VECTORS["env"]
LAYOUT = LayoutResolver(ENV, [TENANT], lambda t: (None, None), lambda: 1000.0).layout(TENANT)
BUCKET = LAYOUT.text_bucket


def uri(key: str) -> str:
    return f"s3://{BUCKET}/{key}"


def test_the_vector_file_is_fictional_and_well_formed():
    assert VECTORS["fictional"] is True and "FICTIONAL" in VECTORS["description"] and VECTORS["role"] == "text"
    for group in ("valid", "invalid", "pythonStricter"):
        names = [c["name"] for c in VECTORS[group]]
        assert names and len(names) == len(set(names)) and all(set(c) == {"name", "key"} for c in VECTORS[group]), group
    assert len(VECTORS["valid"]) >= 8 and len(VECTORS["invalid"]) >= 20


@pytest.mark.parametrize("case", VECTORS["valid"], ids=[c["name"] for c in VECTORS["valid"]])
def test_every_valid_key_is_accepted(case):
    assert LAYOUT.check_text_uri(uri(case["key"])) == (BUCKET, case["key"])


@pytest.mark.parametrize("case", VECTORS["invalid"], ids=[c["name"] for c in VECTORS["invalid"]])
def test_every_invalid_key_is_refused_before_any_request(case):
    # A key with a line feed does not even parse as an object URI (uri-malformed); every other one is refused as a key not of the tenant.
    with pytest.raises(StorageRefused):
        LAYOUT.check_text_uri(uri(case["key"]))


@pytest.mark.parametrize("case", VECTORS["pythonStricter"], ids=[c["name"] for c in VECTORS["pythonStricter"]])
def test_a_key_outside_documents_is_refused_here_though_the_java_check_accepts_it(case):
    with pytest.raises(StorageRefused):
        LAYOUT.check_text_uri(uri(case["key"]))
