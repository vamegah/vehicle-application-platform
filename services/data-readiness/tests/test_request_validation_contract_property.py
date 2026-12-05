"""Task 6.11 (Hypothesis, 200 examples; no database): the service accepts an ingest batch exactly when the SourceRecordBatch
schema of contracts/openapi/data-readiness.yaml accepts it. The service checks a batch in two steps (parse_batch for the
envelope, validate_record for each record so that one bad record never fails its batch); together they must agree with the
contract schema on every generated batch, including ones with near-valid fields, extra fields, wrong types, and the limits."""
from __future__ import annotations
import json
import string
from autoreliance_api import ApiError
from hypothesis import given, settings
from hypothesis import strategies as st
from app.data_readiness.ingest_schema import MAX_RECORDS, parse_batch, validate_record
from openapi_support import CONTRACT, errors
SCHEMA = CONTRACT["components"]["schemas"]["SourceRecordBatch"]
def service_accepts(batch) -> bool:
    try:
        parsed = parse_batch(json.dumps(batch).encode("utf-8"))
    except ApiError:
        return False
    return all(not validate_record(record) for record in parsed.records)
scalars = st.one_of(st.text(max_size=12), st.integers(-2 ** 40, 2 ** 40), st.floats(allow_nan=False, allow_infinity=False), st.booleans(), st.none())
attribute_values = st.one_of(scalars, scalars, scalars, st.lists(st.integers(), max_size=2), st.dictionaries(st.text(max_size=3), st.integers(), max_size=2))
keys = st.one_of(st.text(min_size=1, max_size=20), st.just("x" * 256), st.just("x" * 257), st.just(""), st.integers(), st.none())
entity_types = st.one_of(st.sampled_from(["vehicle", "component-instance", "software-artifact", "configuration-snapshot"]),
                         st.sampled_from(["engine", "", "Vehicle", None, 5, ["vehicle"]]))
def record():
    fields = st.fixed_dictionaries({}, optional={"sourceRecordKey": keys, "entityType": entity_types,
                                                 "attributes": st.one_of(st.dictionaries(st.text(max_size=8), attribute_values, max_size=4),
                                                                         st.lists(st.integers(), max_size=2), st.none(), st.text(max_size=3)),
                                                 "extra": scalars})
    well_formed = st.fixed_dictionaries({"sourceRecordKey": st.text(min_size=1, max_size=20), "entityType": st.just("vehicle"),
                                         "attributes": st.dictionaries(st.text(max_size=8), scalars, max_size=4)})
    return st.one_of(fields, well_formed, well_formed, scalars)
source_systems = st.one_of(
    st.text(alphabet=string.ascii_letters + string.digits + "._-", min_size=1, max_size=70),
    st.text(alphabet=string.ascii_letters + string.digits + "._- \n/", min_size=0, max_size=12), st.sampled_from(["A", "a" * 64, "a" * 65, "-a", "a.b_c-d", "A\n"]),
    st.none(), st.integers())
batches = st.fixed_dictionaries({}, optional={"sourceSystem": source_systems, "records": st.one_of(st.lists(record(), min_size=0, max_size=4), st.none(), st.text(max_size=3)),
                                              "tenantId": scalars})
@settings(max_examples=200, deadline=None)
@given(batch=st.one_of(batches, st.fixed_dictionaries({"sourceSystem": st.just("FICT-SYS"), "records": st.lists(record(), min_size=1, max_size=4)})))
def test_the_service_accepts_a_batch_exactly_when_the_contract_schema_does(batch):
    assert service_accepts(batch) == (errors(SCHEMA, batch) == []), (batch, errors(SCHEMA, batch))
def test_the_record_count_limits_are_the_contracts():
    valid = {"sourceRecordKey": "K", "entityType": "vehicle", "attributes": {}}
    for count, accepted in ((0, False), (1, True), (MAX_RECORDS, True), (MAX_RECORDS + 1, False)):
        batch = {"sourceSystem": "FICT-SYS", "records": [valid] * count}
        assert service_accepts(batch) is accepted and (errors(SCHEMA, batch) == []) is accepted, count
def test_the_record_key_length_limits_are_the_contracts():
    for length, accepted in ((0, False), (1, True), (255, True), (256, True), (257, False)):
        batch = {"sourceSystem": "FICT-SYS", "records": [{"sourceRecordKey": "k" * length, "entityType": "vehicle", "attributes": {}}]}
        assert service_accepts(batch) is accepted and (errors(SCHEMA, batch) == []) is accepted, length
def test_a_trailing_newline_is_not_part_of_a_source_system_name_in_either():
    batch = {"sourceSystem": "FICT-SYS\n", "records": [{"sourceRecordKey": "K", "entityType": "vehicle", "attributes": {}}]}
    assert service_accepts(batch) is False and errors(SCHEMA, batch) != []
