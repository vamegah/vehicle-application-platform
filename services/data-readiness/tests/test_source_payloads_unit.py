"""Task 6.13a unit tests (no containers): the generated typed payload models, the one-model-per-topic rule, and the repository check that
no `source.record.extracted` consumer, group, or topic exists."""
from __future__ import annotations
import importlib
import json
import re
import subprocess
import sys
from pathlib import Path
import pytest
from pydantic import ValidationError
from test_migrations import REPO, SERVICE
TOPICS = ("erp.masterdata.changed", "erp.purchaseorder.updated", "mes.workorder.reported", "mes.quality.inspection.recorded")
PAYLOADS = SERVICE / "app" / "data_readiness" / "source_payloads"
SCHEMAS = REPO / "libs" / "python" / "events" / "src" / "autoreliance_events" / "schemas"
def model(topic: str):
    module = importlib.import_module("app.data_readiness.source_payloads." + topic.replace(".", "_"))
    return module, getattr(module, "".join(p.capitalize() for p in topic.split(".")) + "Payload")
@pytest.mark.parametrize("topic", TOPICS)
def test_each_model_has_exactly_the_fields_of_its_own_schema(topic):
    _, payload = model(topic)
    schema = json.loads((SCHEMAS / f"{topic}.v1.json").read_text(encoding="utf-8"))["properties"]["payload"]
    assert set(payload.model_fields) == set(schema["properties"])
    assert {n for n, f in payload.model_fields.items() if f.is_required()} == set(schema["required"])
@pytest.mark.parametrize("topic", TOPICS)
def test_the_generated_files_are_current(topic):
    proc = subprocess.run([sys.executable, str(REPO / "libs" / "tools" / "generate_event_types.py"), "--check"], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stdout + proc.stderr
def test_the_four_modules_share_no_model_or_import_each_other():
    for topic in TOPICS:
        text = (PAYLOADS / (topic.replace(".", "_") + ".py")).read_text(encoding="utf-8")
        assert not re.search(r"^from \.|^import app|source_payloads", text, re.M), topic
        assert text.count("class ") >= 1 and f"TOPIC = {topic!r}" in text
def test_masterdata_requires_the_identifier_of_its_type():
    _, payload = model("erp.masterdata.changed")
    base = {"masterDataType": "part", "changeType": "created", "changedAt": "2026-11-02T09:00:00Z"}
    with pytest.raises(ValidationError):
        payload.model_validate(base)
    with pytest.raises(ValidationError):
        payload.model_validate({**base, "masterDataType": "supplier", "partNumber": "FICT-PN"})
    assert payload.model_validate({**base, "partNumber": "FICT-PN"}).partNumber == "FICT-PN"
    assert payload.model_validate({**base, "masterDataType": "supplier", "supplierCode": "FICT-SUP"}).supplierCode == "FICT-SUP"
@pytest.mark.parametrize("topic", TOPICS)
def test_an_unknown_field_is_an_error(topic):
    module, payload = model(topic)
    schema = json.loads((SCHEMAS / f"{topic}.v1.json").read_text(encoding="utf-8"))["properties"]["payload"]
    with pytest.raises(ValidationError):
        payload.model_validate({"notAField": 1})
    assert schema["additionalProperties"] is False and module.TOPIC == topic
def test_no_source_record_extracted_consumer_group_or_topic_exists():
    """Searched in services/, libs/ and contracts/; the contract test that asserts its absence is the one allowed mention."""
    allowed = {REPO / "contracts" / "tests" / "test_asyncapi_erp_mes_topics.py", Path(__file__).resolve()}
    skipped = {".venv", "node_modules", "__pycache__", ".git", "target", "build", ".hypothesis", "dist"}
    found = []
    for root in ("services", "libs", "contracts"):
        for path in (REPO / root).rglob("*"):
            if not path.is_file() or skipped & set(path.parts) or path in allowed or path.suffix in {".pyc", ".jar", ".png", ".class"}:
                continue
            try:
                text = path.read_text(encoding="utf-8")
            except (UnicodeDecodeError, OSError):
                continue
            if "source.record.extracted" in text or "source-record-extracted" in text:
                found.append(path.relative_to(REPO).as_posix())
    assert found == []
