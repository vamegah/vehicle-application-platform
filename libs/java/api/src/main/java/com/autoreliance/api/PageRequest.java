package com.autoreliance.api;

import com.autoreliance.api.ApiException.FieldError;
import com.autoreliance.tenancy.TenantPrincipal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The page of a list request (Req 12.11, 12.12): {@code ?cursor=<opaque>&limit=<int>} only. {@code limit} defaults to
 * {@value #DEFAULT_LIMIT} and must be an integer from 1 to {@value #MAX_LIMIT}; {@code offset} and {@code page} are
 * rejected; the cursor must be one the caller's tenant was issued. Every violation is a 400 problem with a pointer.
 */
public record PageRequest(int limit, Optional<String> position) {

    public static final int DEFAULT_LIMIT = 50;
    public static final int MAX_LIMIT = 200;

    /** Parses the query parameters (name to every value given). */
    public static PageRequest parse(Map<String, List<String>> query, TenantPrincipal principal, CursorCodec cursors) {
        for (String forbidden : List.of("offset", "page")) {
            if (query.containsKey(forbidden)) {
                throw ApiException.badRequest("Pagination is cursor-based; " + forbidden + " is not supported.",
                        new FieldError("/" + forbidden, forbidden + " is not supported; use cursor"));
            }
        }
        int limit = DEFAULT_LIMIT;
        List<String> limits = query.get("limit");
        if (limits != null) {
            if (limits.size() != 1 || !limits.get(0).matches("^[0-9]{1,4}$") || Integer.parseInt(limits.get(0)) < 1
                    || Integer.parseInt(limits.get(0)) > MAX_LIMIT) {
                throw ApiException.badRequest("limit must be an integer from 1 to " + MAX_LIMIT + ".",
                        new FieldError("/limit", "must be an integer from 1 to " + MAX_LIMIT));
            }
            limit = Integer.parseInt(limits.get(0));
        }
        List<String> cursor = query.get("cursor");
        if (cursor == null) {
            return new PageRequest(limit, Optional.empty());
        }
        if (cursor.size() != 1) {
            throw CursorCodec.invalid();
        }
        return new PageRequest(limit, Optional.of(cursors.position(principal, cursor.get(0))));
    }
}
