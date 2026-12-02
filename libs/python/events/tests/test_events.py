"""Task 4.1 tests of the Python event library. The shared vectors (libs/test-vectors/events.json) are also run by
the Java library's tests, so equal results in both languages follow from both passing."""
from __future__ import annotations

import copy
import json
import re
from pathlib import Path

import pytest

import autoreliance_events as ev
from autoreliance_events import catalog

VECTORS = json.loads((Path(__file__).resolve().parents[3] / "test-vectors" / "events.json").read_text(encoding="utf-8"))
SOURCE_FIELDS = ("sourceSystem", "naturalKey", "contentHash", "extractedAt")
TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"


def ids(cases, key="name"):
    return [c[key] for c in cases]


def first_event(event_type: str) -> dict:
    return copy.deepcopy(next(v["event"] for v in VECTORS["validEvents"] if v["event"]["eventType"] == event_type))


# ------------------------------------------------------------------ validation


@pytest.mark.parametrize("case", VECTORS["validEvents"], ids=ids(VECTORS["validEvents"]))
def test_valid_events_are_valid_inbound_and_outbound(case):
    result = ev.validate_inbound(json.dumps(case["event"]).encode("utf-8"))
    assert result.status is ev.Status.VALID, result.errors
    assert ev.validate_outbound(case["event"]) is case["event"]


@pytest.mark.parametrize("case", VECTORS["schemaInvalidEvents"], ids=ids(VECTORS["schemaInvalidEvents"]))
def test_schema_invalid_events_are_rejected_with_a_reason(case):
    event = case["event"]
    result = ev.validate_inbound(event)
    known_version = catalog.find(event.get("eventType"), event.get("version")) is not None
    expected = ev.Status.INVALID if known_version or not catalog.is_known_type(str(event.get("eventType"))) else ev.Status.UNSUPPORTED_VERSION
    assert result.status is expected
    assert result.errors and all(re.match(r"^\$", e) for e in result.errors)
    with pytest.raises(ev.EventValidationError):
        ev.validate_outbound(event)


def test_unsupported_version_is_classified():
    event = first_event("release.risk.scored")
    event["version"] = 2
    result = ev.validate_inbound(event)
    assert result.status is ev.Status.UNSUPPORTED_VERSION
    with pytest.raises(ev.EventValidationError):
        ev.validate_outbound(event)


@pytest.mark.parametrize("raw", [b"\xff\xfe", b"not json", b"[1, 2]", json.dumps({"eventType": "no.such.event", "version": 1})])
def test_garbage_and_unknown_types_are_invalid(raw):
    assert ev.validate_inbound(raw).status is ev.Status.INVALID


@pytest.mark.parametrize("field", SOURCE_FIELDS)
@pytest.mark.parametrize("topic", ["erp.masterdata.changed", "erp.purchaseorder.updated", "mes.workorder.reported",
                                   "mes.quality.inspection.recorded", "document.text.extracted"])
def test_source_ingestion_event_missing_a_source_field_is_invalid(topic, field):
    event = first_event(topic)
    del event[field]
    assert ev.validate_inbound(event).status is ev.Status.INVALID


@pytest.mark.parametrize("field", SOURCE_FIELDS)
def test_base_envelope_event_with_a_source_ingestion_field_is_invalid(field):
    event = first_event("release.risk.scored")
    event[field] = "x"
    result = ev.validate_inbound(event)
    assert result.status is ev.Status.INVALID
    assert any(field in e for e in result.errors)


@pytest.mark.parametrize("field", ["traceparent", "tracestate"])
def test_trace_context_in_the_body_is_invalid(field):
    event = first_event("release.risk.scored")
    event[field] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    assert ev.validate_inbound(event).status is ev.Status.INVALID


def test_wrong_event_id_and_content_hash_are_invalid():
    erp = first_event("erp.masterdata.changed")
    erp["eventId"] = "00000000-0000-5000-8000-000000000000"
    assert any("$.eventId" in e for e in ev.validate_inbound(erp).errors)
    erp = first_event("erp.masterdata.changed")
    erp["payload"]["description"] = "changed without a new contentHash"
    assert ev.validate_inbound(erp).status is ev.Status.INVALID


# ------------------------------------------------------------------ canonical JSON and contentHash


@pytest.mark.parametrize("case", VECTORS["contentHash"], ids=ids(VECTORS["contentHash"]))
def test_content_hash_vectors(case):
    assert ev.canonical_json(case["payload"]) == case["canonical"]
    assert ev.content_hash(case["payload"]) == case["sha256"]


@pytest.mark.parametrize("case", VECTORS["contentHashRejects"], ids=ids(VECTORS["contentHashRejects"]))
def test_content_hash_rejects(case):
    with pytest.raises((ValueError, TypeError)):
        ev.content_hash(json.loads(case["json"]))


# ------------------------------------------------------------------ keys and ids


@pytest.mark.parametrize("case", VECTORS["naturalKey"], ids=ids(VECTORS["naturalKey"], "key"))
def test_natural_key_vectors(case):
    assert ev.natural_key(*case["segments"]) == case["key"]
    assert ev.decode_natural_key(case["key"]) == [s.strip() for s in case["segments"]]


@pytest.mark.parametrize("case", VECTORS["naturalKeyRejects"])
def test_natural_key_rejects(case):
    with pytest.raises(ValueError):
        ev.natural_key(*case["segments"])


@pytest.mark.parametrize("case", VECTORS["documentEventId"])
def test_document_event_id_vectors(case):
    assert ev.document_event_id(case["tenantId"], case["canonicalDocumentId"], case["contentSha256"]) == case["eventId"]


@pytest.mark.parametrize("case", VECTORS["sourceRecordEventId"])
def test_source_record_event_id_vectors(case):
    got = ev.source_record_event_id(case["tenantId"], case["eventType"], case["naturalKey"], case["contentHash"], case["extractedAt"])
    assert got == case["eventId"]


@pytest.mark.parametrize("case", VECTORS["canonicalDocumentId"])
def test_canonical_document_id_vectors(case):
    assert ev.canonical_document_id(case["tenantId"], case["sourceSystem"], case["sourceDocKey"]) == case["canonicalDocumentId"]


def test_event_ids_are_stable_for_equal_keys_and_differ_for_different_keys():
    for name in ("documentEventId", "sourceRecordEventId", "canonicalDocumentId"):
        values = [c.get("eventId") or c.get("canonicalDocumentId") for c in VECTORS[name]]
        assert len(set(values)) == len(values), name
    doc = VECTORS["documentEventId"][0]
    assert ev.document_event_id(doc["tenantId"], doc["canonicalDocumentId"], doc["contentSha256"]) == \
        ev.document_event_id(doc["tenantId"], doc["canonicalDocumentId"], doc["contentSha256"])


def test_partition_key_is_tenant_and_canonical_id_and_differs_across_tenants():
    cid = "2a3b4c5d-6e7f-4a8b-9c0d-1e2f3a4b5c6d"
    assert ev.partition_key(TENANT_A, cid) == f"{TENANT_A}:{cid}"
    assert ev.partition_key(TENANT_A, cid) == ev.partition_key(TENANT_A, cid)
    assert ev.partition_key(TENANT_A, cid) != ev.partition_key(TENANT_B, cid)
    with pytest.raises(ValueError):
        ev.partition_key(TENANT_A.upper(), cid)
    with pytest.raises(ValueError):
        ev.partition_key(TENANT_A, " ")


@pytest.mark.parametrize("case", VECTORS["validEvents"], ids=ids(VECTORS["validEvents"]))
def test_partition_key_for_every_valid_event_uses_the_contract_key_field(case):
    event = case["event"]
    definition = catalog.find(event["eventType"], event["version"])
    source = event if definition.key_location == "ENVELOPE" else event["payload"]
    expected = next(source[f] for f in definition.key_fields if source.get(f))
    assert ev.partition_key_for(event) == f"{event['tenantId']}:{expected}"


# ------------------------------------------------------------------ comparator


@pytest.mark.parametrize("case", VECTORS["comparator"], ids=ids(VECTORS["comparator"]))
def test_comparator_vectors(case):
    stored = None if case["stored"] is None else ev.SourceRecordState.from_dict(case["stored"])
    decision = ev.compare(ev.SourceRecordState.from_dict(case["incoming"]), stored)
    assert decision.outcome == case["outcome"]
    assert list(decision.metrics) == case["metrics"]


# ------------------------------------------------------------------ trace headers


def test_trace_context_round_trips_through_record_headers_only():
    ctx = ev.TraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "vendor=fictional")
    headers = ev.inject_trace([("other", b"1"), ("traceparent", b"stale")], ctx)
    assert headers.count(("other", b"1")) == 1
    assert [k for k, _ in headers].count("traceparent") == 1
    assert ev.extract_trace(headers) == ctx
    event = first_event("release.risk.scored")
    assert not any(f in json.dumps(event) for f in ("traceparent", "tracestate"))


@pytest.mark.parametrize("bad", ["", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331", "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
                                 "00-00000000000000000000000000000000-b7ad6b7169203331-01", "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01"])
def test_invalid_traceparent_is_ignored_on_extract_and_refused_on_inject(bad):
    assert ev.extract_trace([("traceparent", bad.encode())]) is None
    with pytest.raises(ValueError):
        ev.inject_trace([], ev.TraceContext(bad))
