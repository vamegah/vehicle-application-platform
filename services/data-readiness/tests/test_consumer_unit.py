"""Task 6.12b unit tests of the consumer process's configuration (no containers). The wiring itself runs in the compose smoke test."""
from __future__ import annotations
import pytest
from app.data_readiness.consumer import parse_tenants
A, B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
def test_tenants_may_be_separated_by_spaces_or_commas_and_are_lowercased():
    assert parse_tenants(f"{A} {B.upper()},{A}") == frozenset({A, B})
@pytest.mark.parametrize("value", ["", "   ", ",", "not-a-uuid", f"{A} nope"])
def test_no_tenant_or_a_malformed_one_stops_the_process(value):
    with pytest.raises((RuntimeError, ValueError)):
        parse_tenants(value)
