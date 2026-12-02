package com.autoreliance.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.tenancy.TenantPrincipal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;

/**
 * Task 4.9 property test (jqwik, 100 tries) over {@link PaginationHarness}: a reference list endpoint pages a tenant's
 * items by (sortKey, id) with the real {@link PageRequest}, {@link CursorCodec}, and {@link ApiEnvelope#page}. Datasets
 * have many tied sort keys; limits range over 1 to 200. All data is fictional.
 */
class CursorPaginationPropertyTest {

    // Feature: autoreliance-phase1-foundation-release-wedge, Property 30: Cursor pagination returns every item exactly once

    static final String TRACE = "0af7651916cd43dd8448eb211c80319c";
    static final CursorCodec CODEC = new CursorCodec(Map.of("k1", ApiLibraryTest.KEY_1), "k1", Duration.ofHours(1),
            Clock.fixed(Instant.parse("2026-12-02T12:00:00Z"), ZoneOffset.UTC));

    record Item(int sortKey, String id) {
        String position() {
            return sortKey + "|" + id;
        }
    }

    static final Comparator<Item> ORDER = Comparator.comparingInt(Item::sortKey).thenComparing(Item::id);

    /** The reference endpoint: items after the cursor position in (sortKey, id) order, at most limit per page. */
    static Function<Map<String, List<String>>, JsonNode> endpoint(TenantPrincipal principal, List<Item> items) {
        List<Item> sorted = items.stream().sorted(ORDER).toList();
        return query -> {
            PageRequest req = PageRequest.parse(query, principal, CODEC);
            List<Item> after = req.position().map(p -> {
                String[] parts = p.split("\\|", 2);
                Item last = new Item(Integer.parseInt(parts[0]), parts[1]);
                return sorted.stream().filter(i -> ORDER.compare(i, last) > 0).toList();
            }).orElse(sorted);
            List<Item> page = after.subList(0, Math.min(req.limit(), after.size()));
            ArrayNode data = ApiEnvelope.mapper().createArrayNode();
            page.forEach(i -> data.addObject().put("id", i.id()).put("sortKey", i.sortKey()));
            String next = after.size() > page.size() ? CODEC.issue(principal, page.get(page.size() - 1).position()) : null;
            return ApiEnvelope.page(data, principal, TRACE, next);
        };
    }

    @Provide
    Arbitrary<List<Integer>> sortKeys() {
        return Arbitraries.integers().between(0, 5).list().ofMinSize(0).ofMaxSize(60);
    }

    @Provide
    Arbitrary<Integer> limits() {
        return Arbitraries.frequencyOf(
                net.jqwik.api.Tuple.of(8, Arbitraries.integers().between(1, 12)),
                net.jqwik.api.Tuple.of(1, Arbitraries.integers().between(13, 200)),
                net.jqwik.api.Tuple.of(1, Arbitraries.just(200)));
    }

    @Property(tries = 100)
    void followingNextCursorReturnsEveryItemExactlyOnceAndCursorsAreTenantBound(@ForAll("sortKeys") List<Integer> keysA,
            @ForAll("sortKeys") List<Integer> keysB, @ForAll("limits") int limit) throws Exception {
        TenantPrincipal a = ApiLibraryTest.principal(ApiLibraryTest.TENANT_A);
        TenantPrincipal b = ApiLibraryTest.principal(ApiLibraryTest.TENANT_B);
        List<Item> itemsA = items(keysA);
        List<Item> itemsB = items(keysB);

        PaginationHarness.Walk walk = PaginationHarness.walk(endpoint(a, itemsA), limit, itemsA.size() + 2);

        List<JsonNode> expected = new ArrayList<>();
        itemsA.stream().sorted(ORDER).forEach(i -> expected.add(ApiEnvelope.mapper().createObjectNode().put("id", i.id()).put("sortKey", i.sortKey())));
        assertThat(walk.items()).as("every item exactly once, in the stable order").isEqualTo(expected);
        assertThat(walk.pages()).isEqualTo(Math.max(1, (itemsA.size() + limit - 1) / limit));
        for (String cursor : walk.cursors()) {
            PaginationHarness.assertRejectedForOtherTenant(endpoint(b, itemsB), cursor);
        }
    }

    static List<Item> items(List<Integer> sortKeys) {
        List<Item> out = new ArrayList<>();
        sortKeys.forEach(k -> out.add(new Item(k, UUID.randomUUID().toString())));
        return out;
    }

    @Example
    void theHarnessFailsForAnEndpointThatRepeatsOrSkipsItems() throws Exception {
        TenantPrincipal a = ApiLibraryTest.principal(ApiLibraryTest.TENANT_A);
        List<Item> items = items(List.of(1, 1, 1, 2, 2));
        // An endpoint that restarts at the beginning on every page repeats items.
        Function<Map<String, List<String>>, JsonNode> repeating = q -> endpoint(a, items).apply(Map.of("limit", q.get("limit")));
        assertThatThrownBy(() -> PaginationHarness.walk(repeating, 2, 10)).isInstanceOf(AssertionError.class).hasMessageContaining("repeats");
        // An endpoint that accepts any tenant's cursor fails the tenant check.
        Function<Map<String, List<String>>, JsonNode> lenient = q -> endpoint(a, items).apply(q);
        String cursor = PaginationHarness.walk(endpoint(a, items), 2, 10).cursors().get(0);
        assertThatThrownBy(() -> PaginationHarness.assertRejectedForOtherTenant(lenient, cursor)).isInstanceOf(AssertionError.class);
    }
}
