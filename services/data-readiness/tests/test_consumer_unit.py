"""Task 6.12b unit tests of the consumer process's configuration (no containers). The wiring itself runs in the compose smoke test."""
from __future__ import annotations
import pytest
import threading
import time
from app.data_readiness.consumer import GROUPS, parse_tenants, poll_forever, start_threads
A, B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
def test_tenants_may_be_separated_by_spaces_or_commas_and_are_lowercased():
    assert parse_tenants(f"{A} {B.upper()},{A}") == frozenset({A, B})
@pytest.mark.parametrize("value", ["", "   ", ",", "not-a-uuid", f"{A} nope"])
def test_no_tenant_or_a_malformed_one_stops_the_process(value):
    with pytest.raises((RuntimeError, ValueError)):
        parse_tenants(value)
def test_the_process_runs_the_five_groups_of_the_data_readiness_consumers():
    assert GROUPS == ("data-readiness-document", "data-readiness-erp-masterdata", "data-readiness-erp-purchaseorder",
                      "data-readiness-mes-workorder", "data-readiness-mes-quality")
class Fake:
    def __init__(self, fail: bool = False):
        self.polls, self.fail = 0, fail
    def poll_once(self, timeout):
        self.polls += 1
        if self.fail:
            raise RuntimeError("simulated failure")
        time.sleep(0.01)
def test_a_failing_group_ends_the_process_and_a_healthy_group_keeps_polling_until_then():
    stop, failed = threading.Event(), threading.Event()
    healthy, broken = Fake(), Fake(fail=True)
    threads = start_threads({"healthy": healthy, "broken": broken}, stop, failed.set)
    assert failed.wait(5), "the failure is reported to the process"
    before = healthy.polls
    time.sleep(0.2)
    assert healthy.polls > before, "the other group is not held up by the failure"
    stop.set()
    for thread in threads:
        thread.join(5)
def test_a_group_that_is_not_delivered_waits_and_polls_again():
    from autoreliance_events.inbox import DeliveryError
    class Flaky:
        polls = 0
        def poll_once(self, timeout):
            self.polls += 1
            if self.polls == 1:
                raise DeliveryError("dead-letter send failed")
            stop.set()
    stop, flaky = threading.Event(), Flaky()
    poll_forever(flaky, stop)
    assert flaky.polls == 2
