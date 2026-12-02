"""Task 4.9 property test (Hypothesis, 100 examples) over autoreliance_api.pagination: a reference list endpoint pages a
tenant's items by (sortKey, id) with the real parse_page, CursorCodec, and page envelope. Datasets have many tied sort
keys; limits range over 1 to 200. All data is fictional."""
from __future__ import annotations

# Feature: autoreliance-phase1-foundation-release-wedge, Property 30: Cursor pagination returns every item exactly once

import uuid

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from autoreliance_api import CursorCodec, page, parse_page
from autoreliance_api.pagination import assert_rejected_for_other_tenant, walk
from test_api import KEY_1, NOW, TRACE, A, B

CODEC = CursorCodec({"k1": KEY_1}, "k1", 3600, lambda: NOW)


def order(item):
    return item["sortKey"], item["id"]


def endpoint(principal, items):
    ordered = sorted(items, key=order)

    def handle(query):
        req = parse_page(query, principal, CODEC)
        after = ordered
        if req.position is not None:
            key, item_id = req.position.split("|", 1)
            last = (int(key), item_id)
            after = [i for i in ordered if order(i) > last]
        chunk = after[:req.limit]
        nxt = CODEC.issue(principal, f"{chunk[-1]['sortKey']}|{chunk[-1]['id']}") if len(after) > len(chunk) else None
        return page([dict(i) for i in chunk], principal, TRACE, nxt)

    return handle


def items(sort_keys):
    return [{"id": str(uuid.uuid4()), "sortKey": k} for k in sort_keys]


sort_keys = st.lists(st.integers(0, 5), max_size=60)
limits = st.one_of(st.integers(1, 12), st.integers(1, 12), st.integers(13, 200), st.just(200))


@settings(max_examples=100, deadline=None)
@given(keys_a=sort_keys, keys_b=sort_keys, limit=limits)
def test_following_next_cursor_returns_every_item_exactly_once_and_cursors_are_tenant_bound(keys_a, keys_b, limit):
    items_a, items_b = items(keys_a), items(keys_b)
    result = walk(endpoint(A, items_a), limit, len(items_a) + 2)
    assert list(result.items) == sorted(items_a, key=order), "every item exactly once, in the stable order"
    assert result.pages == max(1, -(-len(items_a) // limit))
    for cursor in result.cursors:
        assert_rejected_for_other_tenant(endpoint(B, items_b), cursor)


def test_the_harness_fails_for_an_endpoint_that_repeats_items_or_accepts_any_tenant():
    data = items([1, 1, 1, 2, 2])
    restarting = lambda q: endpoint(A, data)({"limit": q["limit"]})  # noqa: E731 - ignores the cursor
    with pytest.raises(AssertionError, match="repeats"):
        walk(restarting, 2, 10)
    cursor = walk(endpoint(A, data), 2, 10).cursors[0]
    with pytest.raises(AssertionError):
        assert_rejected_for_other_tenant(endpoint(A, data), cursor)
