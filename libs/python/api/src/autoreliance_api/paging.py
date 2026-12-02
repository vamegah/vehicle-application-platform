"""The page of a list request (Req 12.11, 12.12; the Java PageRequest): ?cursor=<opaque>&limit=<int> only. limit
defaults to 50 and must be an integer from 1 to 200; offset and page are rejected; the cursor must be one the caller's
tenant was issued. Every violation is a 400 ApiError with a pointer."""
from __future__ import annotations

import re
from dataclasses import dataclass

from .cursors import CursorCodec, invalid
from .problems import ApiError, FieldError

DEFAULT_LIMIT = 50
MAX_LIMIT = 200
_DIGITS = re.compile(r"^[0-9]{1,4}$")


@dataclass(frozen=True)
class PageRequest:
    limit: int
    position: str | None


def parse_page(query, principal, cursors: CursorCodec) -> PageRequest:
    """query: a mapping of name to the list of values (for example starlette's request.query_params via multi_items)."""
    params: dict[str, list[str]] = {}
    items = query.multi_items() if hasattr(query, "multi_items") else query.items()
    for name, value in items:
        params.setdefault(name, []).extend(value if isinstance(value, list) else [value])
    for forbidden in ("offset", "page"):
        if forbidden in params:
            raise ApiError.bad_request(f"Pagination is cursor-based; {forbidden} is not supported.",
                                       FieldError(f"/{forbidden}", f"{forbidden} is not supported; use cursor"))
    limit = DEFAULT_LIMIT
    if "limit" in params:
        values = params["limit"]
        if len(values) != 1 or not _DIGITS.match(values[0]) or not 1 <= int(values[0]) <= MAX_LIMIT:
            raise ApiError.bad_request(f"limit must be an integer from 1 to {MAX_LIMIT}.",
                                       FieldError("/limit", f"must be an integer from 1 to {MAX_LIMIT}"))
        limit = int(values[0])
    if "cursor" not in params:
        return PageRequest(limit, None)
    if len(params["cursor"]) != 1:
        raise invalid()
    return PageRequest(limit, cursors.position(principal, params["cursor"][0]))
