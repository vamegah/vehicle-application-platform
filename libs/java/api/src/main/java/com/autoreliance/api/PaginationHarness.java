package com.autoreliance.api;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import tools.jackson.databind.JsonNode;

/**
 * Reusable check of Property 30 (design "Correctness Properties", Req 12.11, 12.12): following {@code nextCursor} from
 * the first page until it is null returns every item exactly once in a stable order, and a cursor issued for one
 * tenant is rejected for another. Each list endpoint runs it over its handler, given as a function from the query
 * parameters to the envelope body ({@link ApiEnvelope#page}).
 */
public final class PaginationHarness {

    private PaginationHarness() {
    }

    /** Every page of one walk: the items in order, the cursors followed, and the page count. */
    public record Walk(List<JsonNode> items, List<String> cursors, int pages) {
    }

    /**
     * Walks the endpoint with {@code limit} until {@code meta.nextCursor} is null. Fails with {@link AssertionError} when
     * a page has more than {@code limit} items, a page before the last is not full, a page lacks {@code nextCursor},
     * an item comes back twice, or the walk exceeds {@code maxPages}.
     */
    public static Walk walk(Function<Map<String, List<String>>, JsonNode> endpoint, int limit, int maxPages) {
        List<JsonNode> items = new ArrayList<>();
        List<String> cursors = new ArrayList<>();
        Set<JsonNode> seen = new HashSet<>();
        String cursor = null;
        for (int page = 1; ; page++) {
            if (page > maxPages) {
                throw new AssertionError("the walk did not end within " + maxPages + " pages");
            }
            Map<String, List<String>> query = cursor == null ? Map.of("limit", List.of(Integer.toString(limit)))
                    : Map.of("limit", List.of(Integer.toString(limit)), "cursor", List.of(cursor));
            JsonNode body = endpoint.apply(query);
            JsonNode data = body.get("data");
            JsonNode meta = body.get("meta");
            if (data == null || !data.isArray() || meta == null || !meta.has("nextCursor")) {
                throw new AssertionError("page " + page + " is not a list envelope with meta.nextCursor: " + body);
            }
            if (data.size() > limit) {
                throw new AssertionError("page " + page + " has " + data.size() + " items, more than limit " + limit);
            }
            for (JsonNode item : data) {
                if (!seen.add(item)) {
                    throw new AssertionError("page " + page + " repeats " + item);
                }
                items.add(item);
            }
            JsonNode next = meta.get("nextCursor");
            if (next.isNull()) {
                return new Walk(List.copyOf(items), List.copyOf(cursors), page);
            }
            if (data.size() < limit) {
                throw new AssertionError("page " + page + " has " + data.size() + " items and a next cursor; only the last page may be short");
            }
            cursor = next.asString();
            cursors.add(cursor);
        }
    }

    /** Fails unless the other tenant's endpoint rejects {@code cursor} with 400 and pointer {@code /cursor}. */
    public static void assertRejectedForOtherTenant(Function<Map<String, List<String>>, JsonNode> otherTenantEndpoint, String cursor) {
        try {
            otherTenantEndpoint.apply(Map.of("cursor", List.of(cursor)));
        } catch (ApiException e) {
            boolean pointer = e.errors().stream().anyMatch(f -> f.pointer().equals("/cursor"));
            if (e.type() == ProblemType.BAD_REQUEST && pointer) {
                return;
            }
            throw new AssertionError("the other tenant's cursor was rejected with " + e.type() + " " + e.errors(), e);
        }
        throw new AssertionError("a cursor issued for one tenant was accepted for another");
    }
}
