"""The success envelope of every tenant route (contracts/openapi/common/components.yaml Meta and ListMeta, Req 12.9,
12.11): {"data": ..., "meta": {"traceId", "tenantId"}}, and for a page meta.nextCursor (None on the last page). The
tenant always comes from the verified principal, never from the request."""
from __future__ import annotations

import re

_TRACE = re.compile(r"^[0-9a-f]{32}$")


def _meta(principal, trace_id: str) -> dict:
    tenant = getattr(principal, "tenant_id", None)
    if tenant is None:
        raise ValueError("the envelope needs the verified tenant principal")
    if not isinstance(trace_id, str) or not _TRACE.match(trace_id):
        raise ValueError("traceId must be 32 lowercase hex")
    return {"traceId": trace_id, "tenantId": str(tenant)}


def envelope(data, principal, trace_id: str) -> dict:
    return {"data": data, "meta": _meta(principal, trace_id)}


def page(items: list, principal, trace_id: str, next_cursor: str | None) -> dict:
    meta = _meta(principal, trace_id)
    meta["nextCursor"] = next_cursor
    return {"data": list(items), "meta": meta}
