"""Task 7.12c: the shared layout vectors (`libs/test-vectors/storage-layout.json`) through the data-readiness LayoutResolver. The
legacy-integration resolver runs the same file (`StorageLayoutVectorsTest`), so both contexts resolve the same dedicated bucket for a
tenant, and refuse the same invalid entries naming the same field. The file's format is checked here: fictional, unique names,
lowercase UUID tenants, and an expected result of exactly one kind."""
from __future__ import annotations

import json
import re
import uuid
from pathlib import Path

import pytest

from app.data_readiness.storage import LayoutConfigurationError, LayoutResolver

FILE = Path(__file__).resolve().parents[3] / "libs" / "test-vectors" / "storage-layout.json"
DOCUMENT = json.loads(FILE.read_text(encoding="utf-8"))
CASES = DOCUMENT["cases"]
FIELDS = {"storage.layout", "storage.layout.reason", "storage.layout.approval-ref", "storage.layout.approved-at"}


def test_the_vector_file_is_fictional_and_well_formed():
    assert DOCUMENT["fictional"] is True and "FICTIONAL" in DOCUMENT["description"]
    names = [c["name"] for c in CASES]
    assert len(names) == len(set(names)) and len(names) >= 10
    for c in CASES:
        assert set(c) == {"name", "env", "tenantId", "entry", "expected"}, c["name"]
        assert re.fullmatch(r"[a-z0-9]{2,8}", c["env"]) and str(uuid.UUID(c["tenantId"])) == c["tenantId"], c["name"]
        assert c["entry"] is None or set(c["entry"]) <= FIELDS, c["name"]
        assert set(c["expected"]) in ({"layout", "raw", "text"}, {"invalid"}), c["name"]
        assert "fictional" in (c["entry"] or {}).get("storage.layout.approval-ref", "fictional") or "invalid" in c["expected"], c["name"]


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_every_vector_resolves_as_expected(case):
    tenant, entry, expected = case["tenantId"], case["entry"], case["expected"]
    read = lambda t: (entry, 1 if entry is not None else None)  # noqa: E731
    if "invalid" in expected:
        with pytest.raises(LayoutConfigurationError) as failed:
            LayoutResolver(case["env"], [tenant], read)
        assert failed.value.tenant == tenant and expected["invalid"] in str(failed.value)
        return
    layout = LayoutResolver(case["env"], [tenant], read).layout(tenant)
    assert (layout.layout, layout.raw_bucket, layout.text_bucket) == (expected["layout"], expected["raw"], expected["text"])
    assert len(layout.text_bucket) <= 63
