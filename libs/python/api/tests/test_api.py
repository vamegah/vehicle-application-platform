"""Task 4.8 unit tests: envelope shape, every problem status, identical 404 bodies, cursors (round trip, tampered,
expired, other tenant, rotation, the cross-language vector), limit bounds, offset/page rejection, FastAPI handlers."""
from __future__ import annotations

import base64
import json
import uuid
from dataclasses import dataclass

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from autoreliance_api import (ApiError, CursorCodec, ProblemType, codec_from_fields, envelope, from_exception, not_found, page,
                              parse_page, problem)
from autoreliance_api.fastapi_handlers import install

TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
TRACE = "0af7651916cd43dd8448eb211c80319c"
NOW = 1796212800  # 2026-12-02T12:00:00Z
KEY_1 = b"fictional-cursor-key-one-32-bytes!!"
KEY_2 = b"fictional-cursor-key-two-32-bytes!!"
# libs/java/api ApiLibraryTest asserts the same payload bytes for the same inputs (the format is shared across languages).
SHARED_PAYLOAD = '{"v":1,"kid":"k1","t":"0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d","p":"fictional-position","e":1796216400}'


@dataclass(frozen=True)
class Principal:
    tenant_id: uuid.UUID


A, B = Principal(uuid.UUID(TENANT_A)), Principal(uuid.UUID(TENANT_B))


def codec(now=NOW) -> CursorCodec:
    return CursorCodec({"k1": KEY_1}, "k1", 3600, lambda: now)


def bad_request(fn, pointer):
    with pytest.raises(ApiError) as e:
        fn()
    assert e.value.type is ProblemType.BAD_REQUEST
    assert pointer in [x.pointer for x in e.value.errors]


# ---------------------------------------------------------------------- envelope

def test_the_envelope_carries_data_and_the_verified_tenant():
    body = envelope({"verdict": "fictional"}, A, TRACE)
    assert body == {"data": {"verdict": "fictional"}, "meta": {"traceId": TRACE, "tenantId": TENANT_A}}


def test_a_page_carries_next_cursor_or_null():
    assert page([1, 2], A, TRACE, "next")["meta"] == {"traceId": TRACE, "tenantId": TENANT_A, "nextCursor": "next"}
    last = page([1, 2], A, TRACE, None)
    assert last["meta"]["nextCursor"] is None and json.loads(json.dumps(last))["meta"]["nextCursor"] is None


def test_the_envelope_refuses_a_missing_principal_or_a_bad_trace_id():
    with pytest.raises(ValueError):
        envelope({}, object(), TRACE)
    with pytest.raises(ValueError):
        envelope({}, A, "not-a-trace")


# ---------------------------------------------------------------------- problems

@pytest.mark.parametrize("type_", list(ProblemType))
def test_every_problem_status_has_the_contract_shape(type_):
    status, body = problem(type_, "fictional detail", TRACE)
    assert status == type_.status == body["status"]
    assert body["type"].startswith("https://errors.autoreliance.example/") and body["title"]
    assert uuid.UUID(body["correlationId"]) and body["traceId"] == TRACE and "instance" not in body


def test_the_required_statuses_are_mapped():
    class PrincipalVerificationError(Exception):
        pass

    class TenantMismatchError(PermissionError):
        pass

    assert {t.status for t in ProblemType} >= {400, 401, 403, 404, 413, 504}
    assert from_exception(ApiError.bad_request("bad"), TRACE)[0] == 400
    assert from_exception(PrincipalVerificationError("expired"), TRACE)[0] == 401
    assert from_exception(TenantMismatchError("other tenant"), TRACE)[0] == 403
    assert from_exception(ApiError.not_found(), TRACE)[0] == 404
    assert from_exception(ApiError(ProblemType.PAYLOAD_TOO_LARGE, "too large"), TRACE)[0] == 413
    try:
        try:
            raise TimeoutError("fictional timeout")
        except TimeoutError as t:
            raise RuntimeError("wrapped") from t
    except RuntimeError as wrapped:
        assert from_exception(wrapped, TRACE)[0] == 504
    status, body = from_exception(ValueError("secret internal detail"), TRACE)
    assert status == 500 and "secret internal detail" not in json.dumps(body) and "ValueError" not in json.dumps(body)


def test_a_cross_tenant_not_found_is_identical_to_a_missing_entity_not_found():
    _, missing = not_found(TRACE)
    _, other = from_exception(ApiError.not_found(), TRACE)
    missing.pop("correlationId")
    other.pop("correlationId")
    assert missing == other and TENANT_A not in json.dumps(missing)


# ---------------------------------------------------------------------- cursors

def test_a_cursor_round_trips_for_its_tenant():
    cursor = codec().issue(A, "2026-12-01T10:00:00Z|fictional-id-42")
    assert len(cursor) <= 512 and "=" not in cursor
    assert codec(NOW + 60).position(A, cursor) == "2026-12-01T10:00:00Z|fictional-id-42"


def test_the_cursor_format_is_shared_with_java():
    cursor = codec().issue(A, "fictional-position")
    body = json.loads(base64.urlsafe_b64decode(cursor.split(".")[0] + "=="))
    assert body == {"v": 1, "kid": "k1", "t": TENANT_A, "p": "fictional-position", "e": NOW + 3600}
    raw_body, raw_sig = cursor.split(".")
    assert base64.urlsafe_b64decode(raw_body + "==").decode() == SHARED_PAYLOAD
    import hashlib
    import hmac
    assert base64.urlsafe_b64decode(raw_sig + "==") == hmac.new(KEY_1, raw_body.encode(), hashlib.sha256).digest()


def test_a_cursor_issued_for_tenant_a_is_rejected_for_tenant_b():
    cursor = codec().issue(A, "fictional-position")
    bad_request(lambda: codec().position(B, cursor), "/cursor")


def test_a_tampered_malformed_or_expired_cursor_is_rejected():
    cursor = codec().issue(A, "fictional-position")
    body, sig = cursor.split(".")
    forged = json.loads(base64.urlsafe_b64decode(body + "=="))
    forged["p"] = "another-position"
    tampered = base64.urlsafe_b64encode(json.dumps(forged).encode()).rstrip(b"=").decode() + "." + sig
    for bad in (tampered, f"{body}.{sig[1:]}", "garbage", "a.b.c", "", "x" * 600, f"{body}.", None):
        bad_request(lambda bad=bad: codec().position(A, bad), "/cursor")
    bad_request(lambda: codec(NOW + 3600).position(A, cursor), "/cursor")
    assert codec(NOW + 3599).position(A, cursor) == "fictional-position"


def test_a_rotated_key_still_verifies_and_an_unknown_key_does_not():
    old = codec().issue(A, "fictional-position")
    rotated = codec_from_fields({"kid": "k2", "key": base64.b64encode(KEY_2).decode(), "previousKid": "k1",
                                 "previousKey": base64.b64encode(KEY_1).decode()}, clock=lambda: NOW)
    assert rotated.position(A, old) == "fictional-position"
    bad_request(lambda: CursorCodec({"k2": KEY_2}, "k2", 3600, lambda: NOW).position(A, old), "/cursor")
    with pytest.raises(ValueError):
        CursorCodec({"k1": b"short"}, "k1")


# ---------------------------------------------------------------------- page request

def test_limit_defaults_and_is_bounded():
    assert parse_page({}, A, codec()).limit == 50
    assert parse_page({"limit": ["200"]}, A, codec()).limit == 200
    for bad in ("201", "0", "-1", "abc", "1.5", "99999"):
        bad_request(lambda bad=bad: parse_page({"limit": [bad]}, A, codec()), "/limit")
    bad_request(lambda: parse_page({"limit": ["10", "20"]}, A, codec()), "/limit")


def test_offset_and_page_are_rejected():
    bad_request(lambda: parse_page({"offset": ["10"]}, A, codec()), "/offset")
    bad_request(lambda: parse_page({"page": ["2"]}, A, codec()), "/page")


def test_a_page_request_decodes_its_cursor():
    cursor = codec().issue(A, "fictional-position")
    assert parse_page({"cursor": [cursor], "limit": ["25"]}, A, codec()).position == "fictional-position"
    bad_request(lambda: parse_page({"cursor": [cursor]}, B, codec()), "/cursor")


# ---------------------------------------------------------------------- FastAPI handlers

def test_fastapi_handlers_return_problem_json():
    app = FastAPI()
    install(app, lambda: TRACE)

    @app.get("/api/v1/data-readiness/reports")
    def reports(request: Request):
        parse_page(request.query_params, A, codec())
        return page([], A, TRACE, None)

    @app.get("/api/v1/data-readiness/reports/{report_id}")
    def report(report_id: str):
        raise ApiError.not_found()

    client = TestClient(app, raise_server_exceptions=False)
    ok = client.get("/api/v1/data-readiness/reports?limit=10")
    assert ok.status_code == 200 and ok.json()["meta"]["nextCursor"] is None
    for url, status, pointer in (("/api/v1/data-readiness/reports?offset=5", 400, "/offset"),
                                 ("/api/v1/data-readiness/reports?limit=500", 400, "/limit"),
                                 ("/api/v1/data-readiness/reports?cursor=garbage", 400, "/cursor")):
        r = client.get(url)
        assert r.status_code == status and r.headers["content-type"] == "application/problem+json"
        assert [e["pointer"] for e in r.json()["errors"]] == [pointer]
    nf = client.get("/api/v1/data-readiness/reports/fictional")
    assert nf.status_code == 404 and nf.json()["detail"] == "The requested resource does not exist."

