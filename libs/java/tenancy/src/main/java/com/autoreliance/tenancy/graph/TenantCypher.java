package com.autoreliance.tenancy.graph;

import com.autoreliance.tenancy.TenantPrincipal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Tenant-scoped Cypher builder (design "Neo4j tenancy without Enterprise multi-database", Req 15.3, 4.3). Every node a
 * statement matches or writes carries the label {@code Tenant_<id>} (hyphens replaced by underscores) and the property
 * {@code tenantId}; both are injected here, and every value travels as a parameter. Labels and relationship types come
 * from the context's {@link GraphVocabulary}; property keys are camelCase identifiers and never {@code tenantId}. There
 * is no method that takes Cypher text.
 */
public final class TenantCypher {

    public static final String TENANT_PROPERTY = "tenantId";
    public static final int MAX_DEPTH = 5;
    public static final int MAX_LIMIT = 10_000;
    private static final Pattern KEY = Pattern.compile("^[a-z][A-Za-z0-9]{0,63}$");

    private final UUID tenant;
    private final String tenantLabel;
    private final GraphVocabulary vocabulary;

    private TenantCypher(UUID tenant, GraphVocabulary vocabulary) {
        if (tenant == null) {
            throw new IllegalArgumentException("a graph statement needs a tenant");
        }
        this.tenant = tenant;
        this.tenantLabel = tenantLabel(tenant);
        this.vocabulary = vocabulary;
    }

    /** Statements for the verified principal's tenant. */
    public static TenantCypher forPrincipal(TenantPrincipal principal, GraphVocabulary vocabulary) {
        return new TenantCypher(principal.tenantId(), vocabulary);
    }

    /** Statements for a tenant verified another way (a Kafka consumer after the inbox tenant check). */
    public static TenantCypher forTenant(UUID tenant, GraphVocabulary vocabulary) {
        return new TenantCypher(tenant, vocabulary);
    }

    /** {@code Tenant_<uuid with underscores>}. */
    public static String tenantLabel(UUID tenant) {
        return "Tenant_" + tenant.toString().replace('-', '_');
    }

    /** {@code MATCH (n:Label:Tenant_x) WHERE n.tenantId = $tenantId AND n.k = $w0 ... RETURN n LIMIT $limit}. */
    public CypherStatement matchNodes(String label, Map<String, ?> where, int limit) {
        Map<String, Object> params = base();
        StringBuilder q = new StringBuilder("MATCH (n:").append(node(label)).append(") WHERE n.tenantId = $tenantId");
        appendEquals(q, "n", where, "w", params);
        q.append(" RETURN n LIMIT $limit");
        params.put("limit", limit(limit));
        return new CypherStatement(q.toString(), params);
    }

    /**
     * The nodes of one label whose {@code keyProperty} is one of {@code values} (task 9.11a, a batched read of nodes found by a traversal):
     * {@code MATCH (n:Label:Tenant_x) WHERE n.tenantId = $tenantId AND n.k IN $values RETURN n LIMIT $limit}.
     */
    public CypherStatement matchNodesIn(String label, String keyProperty, List<String> values, int limit) {
        if (values == null || values.isEmpty()) {
            throw new IllegalArgumentException("at least one value");
        }
        Map<String, Object> params = base();
        params.put("values", values(Map.of("values", values)).get("values"));
        params.put("limit", limit(limit));
        return new CypherStatement("MATCH (n:" + node(label) + ") WHERE n.tenantId = $tenantId AND n.`" + key(keyProperty) + "` IN $values RETURN n LIMIT $limit",
                params);
    }

    /** Creates or updates one node identified by {@code key} (never by tenantId alone). */
    public CypherStatement mergeNode(String label, Map<String, ?> key, Map<String, ?> properties) {
        requireNonEmpty(key, "key");
        Map<String, Object> params = base();
        String q = "MERGE (n:" + node(label) + " {tenantId: $tenantId" + inlineMap(key, "k", params) + "}) SET n += $props RETURN n";
        params.put("props", values(properties));
        return new CypherStatement(q, params);
    }

    /** Creates or updates a relationship between two existing nodes of this tenant; the relationship carries tenantId. */
    public CypherStatement mergeRelationship(String fromLabel, Map<String, ?> fromKey, String type, String toLabel, Map<String, ?> toKey,
            Map<String, ?> properties) {
        requireNonEmpty(fromKey, "fromKey");
        requireNonEmpty(toKey, "toKey");
        Map<String, Object> params = base();
        String q = "MATCH (a:" + node(fromLabel) + " {tenantId: $tenantId" + inlineMap(fromKey, "a", params) + "}) "
                + "MATCH (b:" + node(toLabel) + " {tenantId: $tenantId" + inlineMap(toKey, "b", params) + "}) "
                + "MERGE (a)-[r:`" + vocabulary.type(type) + "`]->(b) SET r += $props, r.tenantId = $tenantId RETURN r";
        params.put("props", values(properties));
        return new CypherStatement(q, params);
    }

    /**
     * Deletes the outgoing relationships of {@code type} from one node to nodes of {@code toLabel} whose {@code toKeyProperty} is not in
     * {@code keep} (task 9.2: a newer version of an entity replaces its relationship set). Only relationships and end nodes of this tenant
     * match; nodes are never deleted. Returns one row with {@code removed}, the number of relationships deleted.
     */
    public CypherStatement deleteOutgoingExcept(String fromLabel, Map<String, ?> fromKey, String type, String toLabel, String toKeyProperty,
            List<String> keep) {
        requireNonEmpty(fromKey, "fromKey");
        Map<String, Object> params = base();
        String q = "MATCH (a:" + node(fromLabel) + " {tenantId: $tenantId" + inlineMap(fromKey, "a", params) + "})"
                + "-[r:`" + vocabulary.type(type) + "`]->(b:" + node(toLabel) + ") "
                + "WHERE r.tenantId = $tenantId AND b.tenantId = $tenantId AND NOT b.`" + key(toKeyProperty) + "` IN $keep "
                + "DELETE r RETURN count(r) AS removed";
        params.put("keep", values(Map.of("keep", keep == null ? List.<String>of() : keep)).get("keep"));
        return new CypherStatement(q, params);
    }

    /**
     * One hop from a set of nodes of one label (task 9.4, a level of a breadth-first traversal): every relationship of {@code types}, in
     * either direction, from a node of {@code fromLabel} whose {@code keyProperty} is in {@code from} to a node of this tenant. Matching
     * the start nodes on their label uses the label's {@code (tenantId, canonicalId)} index. Returns {@code from} (the start node's key),
     * {@code type}, {@code outgoing} (true when the relationship starts at the start node), {@code labels} (the other end's labels), and
     * {@code key} (the other end's {@code keyProperty}). Only those values travel, not the node's properties (task 9.8).
     */
    public CypherStatement expand(String fromLabel, String keyProperty, List<String> from, Set<String> types, int limit) {
        if (from == null || from.isEmpty()) {
            throw new IllegalArgumentException("at least one start node");
        }
        if (types == null || types.isEmpty()) {
            throw new IllegalArgumentException("at least one relationship type");
        }
        StringBuilder rel = new StringBuilder();
        types.stream().sorted().forEach(t -> rel.append(rel.isEmpty() ? "" : "|").append('`').append(vocabulary.type(t)).append('`'));
        String k = key(keyProperty);
        Map<String, Object> params = base();
        params.put("from", values(Map.of("from", from)).get("from"));
        String q = "MATCH (n:" + node(fromLabel) + ") WHERE n.tenantId = $tenantId AND n.`" + k + "` IN $from "
                + "MATCH (n)-[r:" + rel + "]-(m:`" + tenantLabel + "`) WHERE r.tenantId = $tenantId AND m.tenantId = $tenantId "
                + "RETURN n.`" + k + "` AS from, type(r) AS type, startNode(r) = n AS outgoing, labels(m) AS labels, m.`" + k + "` AS key "
                + "LIMIT $limit";
        params.put("limit", limit(limit));
        return new CypherStatement(q, params);
    }

    /**
     * The neighbourhood of one node, up to {@code maxDepth} hops over {@code types}, as paths whose every node and
     * relationship belongs to this tenant (an edge to another tenant's node is never followed).
     */
    public CypherStatement neighborhood(String label, Map<String, ?> key, Set<String> types, int maxDepth, int limit) {
        requireNonEmpty(key, "key");
        if (types == null || types.isEmpty()) {
            throw new IllegalArgumentException("at least one relationship type");
        }
        if (maxDepth < 1 || maxDepth > MAX_DEPTH) {
            throw new IllegalArgumentException("maxDepth must be 1 to " + MAX_DEPTH);
        }
        StringBuilder rel = new StringBuilder();
        types.stream().sorted().forEach(t -> rel.append(rel.isEmpty() ? "" : "|").append('`').append(vocabulary.type(t)).append('`'));
        Map<String, Object> params = base();
        String q = "MATCH (n:" + node(label) + " {tenantId: $tenantId" + inlineMap(key, "k", params) + "}) "
                + "MATCH p = (n)-[:" + rel + "*1.." + maxDepth + "]-(m:`" + tenantLabel + "`) "
                + "WHERE all(x IN nodes(p) WHERE x.tenantId = $tenantId AND '" + tenantLabel + "' IN labels(x)) "
                + "AND all(r IN relationships(p) WHERE r.tenantId = $tenantId) "
                + "RETURN p LIMIT $limit";
        params.put("limit", limit(limit));
        return new CypherStatement(q, params);
    }

    // ------------------------------------------------------------------ helpers

    private Map<String, Object> base() {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put(TENANT_PROPERTY, tenant.toString());
        return params;
    }

    private String node(String label) {
        return "`" + vocabulary.label(label) + "`:`" + tenantLabel + "`";
    }

    private static void appendEquals(StringBuilder q, String var, Map<String, ?> where, String prefix, Map<String, Object> params) {
        int i = 0;
        for (Map.Entry<String, ?> e : sorted(where)) {
            String p = prefix + i++;
            q.append(" AND ").append(var).append(".`").append(key(e.getKey())).append("` = $").append(p);
            params.put(p, value(e.getValue()));
        }
    }

    private static String inlineMap(Map<String, ?> map, String prefix, Map<String, Object> params) {
        StringBuilder out = new StringBuilder();
        int i = 0;
        for (Map.Entry<String, ?> e : sorted(map)) {
            String p = prefix + i++;
            out.append(", `").append(key(e.getKey())).append("`: $").append(p);
            params.put(p, value(e.getValue()));
        }
        return out.toString();
    }

    private static Map<String, Object> values(Map<String, ?> properties) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, ?> e : sorted(properties)) {
            out.put(key(e.getKey()), value(e.getValue()));
        }
        return out;
    }

    private static List<? extends Map.Entry<String, ?>> sorted(Map<String, ?> map) {
        return map == null ? List.of() : map.entrySet().stream().sorted(Map.Entry.comparingByKey()).toList();
    }

    private static String key(String k) {
        if (k == null || !KEY.matcher(k).matches()) {
            throw new IllegalArgumentException("invalid property key " + k);
        }
        if (TENANT_PROPERTY.equals(k)) {
            throw new IllegalArgumentException("tenantId is set by the builder, never by the caller");
        }
        return k;
    }

    private static Object value(Object v) {
        if (v instanceof String || v instanceof Long || v instanceof Integer || v instanceof Double || v instanceof Boolean) {
            return v;
        }
        if (v instanceof List<?> list) {
            for (Object o : list) {
                if (!(o instanceof String || o instanceof Long || o instanceof Integer || o instanceof Double || o instanceof Boolean)) {
                    throw new IllegalArgumentException("list properties hold scalars only");
                }
            }
            return List.copyOf(list);
        }
        throw new IllegalArgumentException("unsupported property value " + (v == null ? "null" : v.getClass().getSimpleName()));
    }

    private static void requireNonEmpty(Map<String, ?> map, String what) {
        if (map == null || map.isEmpty()) {
            throw new IllegalArgumentException(what + " must name at least one property");
        }
    }

    private static long limit(int limit) {
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("limit must be 1 to " + MAX_LIMIT);
        }
        return limit;
    }
}
