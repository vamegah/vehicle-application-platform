"""Shared API response library, Python (task 4.8; the same rules as libs/java/api): the { data, meta } envelope with
the tenant from the verified principal, RFC 9457 problem+json, and signed, tenant-bound cursor pagination.

The principal is any object with a `tenant_id` (an autoreliance_tenancy.TenantPrincipal in services); the local
packages are not published to a package index, so this package does not import autoreliance-tenancy."""
from .cursors import DEFAULT_TTL, MAX_LENGTH, CursorCodec, codec_from_fields
from .envelope import envelope, page
from .pagination import Walk, assert_rejected_for_other_tenant, walk
from .paging import DEFAULT_LIMIT, MAX_LIMIT, PageRequest, parse_page
from .problems import (BASE, CONTENT_TYPE, NOT_FOUND_DETAIL, ApiError, FieldError, ProblemType, from_exception, not_found,
                       problem)

__all__ = [
    "DEFAULT_TTL", "MAX_LENGTH", "CursorCodec", "codec_from_fields", "envelope", "page", "DEFAULT_LIMIT", "MAX_LIMIT",
    "PageRequest", "parse_page", "Walk", "assert_rejected_for_other_tenant", "walk", "BASE", "CONTENT_TYPE", "NOT_FOUND_DETAIL", "ApiError", "FieldError", "ProblemType",
    "from_exception", "not_found", "problem",
]
