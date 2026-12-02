"""Reusable check of Property 30 (design "Correctness Properties", Req 12.11, 12.12; the Java PaginationHarness):
following nextCursor from the first page until it is null returns every item exactly once in a stable order, and a
cursor issued for one tenant is rejected for another. Each list endpoint runs it over its handler, given as a function
from the query parameters ({name: [values]}) to the envelope body (envelope.page)."""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Callable

from .problems import ApiError, ProblemType

Endpoint = Callable[[dict], dict]


@dataclass(frozen=True)
class Walk:
    items: tuple
    cursors: tuple
    pages: int


def walk(endpoint: Endpoint, limit: int, max_pages: int) -> Walk:
    """Fails with AssertionError when a page has more than limit items, a page before the last is short, a page lacks
    meta.nextCursor, an item comes back twice, or the walk exceeds max_pages."""
    items, cursors, seen, cursor, page = [], [], set(), None, 0
    while True:
        page += 1
        if page > max_pages:
            raise AssertionError(f"the walk did not end within {max_pages} pages")
        query = {"limit": [str(limit)]} | ({"cursor": [cursor]} if cursor else {})
        body = endpoint(query)
        data, meta = body.get("data"), body.get("meta")
        if not isinstance(data, list) or not isinstance(meta, dict) or "nextCursor" not in meta:
            raise AssertionError(f"page {page} is not a list envelope with meta.nextCursor: {body}")
        if len(data) > limit:
            raise AssertionError(f"page {page} has {len(data)} items, more than limit {limit}")
        for item in data:
            key = json.dumps(item, sort_keys=True)
            if key in seen:
                raise AssertionError(f"page {page} repeats {item}")
            seen.add(key)
            items.append(item)
        if meta["nextCursor"] is None:
            return Walk(tuple(items), tuple(cursors), page)
        if len(data) < limit:
            raise AssertionError(f"page {page} has {len(data)} items and a next cursor; only the last page may be short")
        cursor = meta["nextCursor"]
        cursors.append(cursor)


def assert_rejected_for_other_tenant(other_tenant_endpoint: Endpoint, cursor: str) -> None:
    """Fails unless the other tenant's endpoint rejects cursor with 400 and pointer /cursor."""
    try:
        other_tenant_endpoint({"cursor": [cursor]})
    except ApiError as e:
        if e.type is ProblemType.BAD_REQUEST and any(f.pointer == "/cursor" for f in e.errors):
            return
        raise AssertionError(f"the other tenant's cursor was rejected with {e.type.name} {e.errors}") from e
    raise AssertionError("a cursor issued for one tenant was accepted for another")
