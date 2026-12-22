package com.autoreliance.integrationintelligence.identity;

import com.autoreliance.events.EventIds;
import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository.GraphNode;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The handler of group {@value #GROUP} on {@value #TOPIC} (task 9.2, Req 4.1, 4.2, 4.4, 4.5): it builds the Dependency_Graph from identity
 * events. The inbox consumer has already validated the event, checked its tenant, recorded its eventId, and bound {@code app.tenant_id};
 * this handler runs in that transaction.
 *
 * <p>Mapping (decided by the user on 2026-12-21):
 * <ul>
 * <li>{@code software-artifact}: a {@code FirmwareVersion} node whose canonicalId is the artifact's; an {@code Ecu} node and a
 * {@code CalibrationFile} node whose canonicalIds are derived from the tenant, the label, and the attribute value (UUID v5), so one ECU or
 * one calibration is one node across artifacts; {@code FirmwareVersion -INSTALLED_ON-> Ecu} and
 * {@code FirmwareVersion -CALIBRATED_BY-> CalibrationFile}.</li>
 * <li>{@code configuration-snapshot}: a {@code ConfigurationSnapshot} node and {@code ConfigurationSnapshot -DEPENDS_ON-> FirmwareVersion}
 * for each artifact it lists. A snapshot that names an artifact the graph does not know yet is held in the bounded retry buffer
 * ({@link HeldIdentityEvents}) and applied when the artifact arrives; {@link IdentityRetrySweeper} retries it and routes it to the
 * dead-letter topic after the attempt limit.</li>
 * <li>Vehicle and component-instance events change nothing. COMMUNICATES_WITH, Sensor, and CloudService have no source in the Phase 1
 * identity events, so nothing here creates them.</li>
 * </ul>
 *
 * <p>Order and duplicate tolerance (Req 4.4): a node is written only when the event's entityVersion is higher than the stored
 * {@code version}; an equal or older event changes nothing. A newer snapshot replaces the node's whole relationship set. A software
 * artifact's attributes are the triple that its Canonical_ID is resolved from, so they do not change between versions of one artifact; a
 * newer version of an artifact re-asserts the same ECU and calibration. The relationship writes are idempotent and run on every delivery
 * from the stored node, so a delivery that wrote the node but failed before its relationships repairs them on redelivery.
 */
public final class IdentityGraphProjection implements EventHandler {

    public static final String GROUP = "integration-intelligence-identity";
    public static final String TOPIC = "vehicle.identity.resolved";
    static final UUID DERIVED_NAMESPACE = UUID.fromString("b2d7c1e4-6a3f-4f58-9c0a-7e1d2f3a4b5c");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final DependencyGraphRepository graph;
    private final HeldIdentityEvents held;

    public IdentityGraphProjection(DependencyGraphRepository graph) {
        this(graph, new HeldIdentityEvents());
    }

    IdentityGraphProjection(DependencyGraphRepository graph, HeldIdentityEvents held) {
        this.graph = graph;
        this.held = held;
    }

    HeldIdentityEvents held() {
        return held;
    }

    /** The Canonical_ID of an ECU or calibration node: the same value of one tenant is always the same node. */
    public static UUID derivedId(UUID tenant, String label, String value) {
        return EventIds.uuid5(DERIVED_NAMESPACE, tenant + "|" + label + "|" + value);
    }

    @Override
    public void handle(Connection connection, InboundEvent event) throws SQLException {
        JsonNode payload = event.envelope().get("payload");
        switch (payload.get("entityType").asString()) {
            case "software-artifact" -> {
                applyArtifact(event.tenantId(), payload);
                releaseWaiting(connection, event.tenantId(), canonicalId(payload));
            }
            case "configuration-snapshot" -> snapshot(connection, event, payload);
            default -> {
                // vehicle and component-instance: not part of the Dependency_Graph.
            }
        }
    }

    // ------------------------------------------------------------------ software artifact

    private void applyArtifact(UUID tenant, JsonNode payload) {
        UUID id = canonicalId(payload);
        JsonNode attributes = payload.get("attributes");
        String ecu = required(attributes, "ecu");
        String firmware = required(attributes, "firmwareVersion");
        String calibration = required(attributes, "calibrationId");
        boolean written = graph.mergeNodeIfNewer(tenant, DependencyGraph.FIRMWARE_VERSION, id, version(payload),
                Map.of("name", firmware, "ecu", ecu, "calibrationId", calibration));
        String effectiveEcu = ecu;
        String effectiveCalibration = calibration;
        if (!written) {
            Map<String, Object> stored = graph.find(tenant, DependencyGraph.FIRMWARE_VERSION, id).orElseThrow().properties();
            effectiveEcu = String.valueOf(stored.get("ecu"));
            effectiveCalibration = String.valueOf(stored.get("calibrationId"));
        }
        UUID ecuId = derivedId(tenant, DependencyGraph.ECU, effectiveEcu);
        UUID calibrationId = derivedId(tenant, DependencyGraph.CALIBRATION_FILE, effectiveCalibration);
        graph.mergeNode(tenant, DependencyGraph.ECU, ecuId, Map.of("name", effectiveEcu, DependencyGraph.VERSION, 1L));
        graph.mergeNode(tenant, DependencyGraph.CALIBRATION_FILE, calibrationId, Map.of("name", effectiveCalibration, DependencyGraph.VERSION, 1L));
        link(tenant, DependencyGraph.FIRMWARE_VERSION, id, DependencyGraph.INSTALLED_ON, DependencyGraph.ECU, Set.of(ecuId));
        link(tenant, DependencyGraph.FIRMWARE_VERSION, id, DependencyGraph.CALIBRATED_BY, DependencyGraph.CALIBRATION_FILE, Set.of(calibrationId));
    }

    // ------------------------------------------------------------------ configuration snapshot

    private void snapshot(Connection connection, InboundEvent event, JsonNode payload) throws SQLException {
        UUID tenant = event.tenantId();
        UUID id = canonicalId(payload);
        int version = version(payload);
        Optional<GraphNode> stored = graph.find(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, id);
        if (stored.isPresent() && stored.get().properties().get(DependencyGraph.VERSION) instanceof Number n && n.longValue() >= version) {
            // Equal or older than the applied version: repair the relationships from the stored node (a crash may have cut the last delivery
            // short), change nothing else, and hold nothing.
            applySnapshot(tenant, payload);
            held.deleteUpTo(connection, tenant, id, ((Number) stored.get().properties().get(DependencyGraph.VERSION)).intValue());
            return;
        }
        List<UUID> missing = missing(tenant, references(payload));
        if (!missing.isEmpty()) {
            held.hold(connection, event, id, version, missing);
            return;
        }
        applySnapshot(tenant, payload);
        held.deleteUpTo(connection, tenant, id, version);
    }

    private void applySnapshot(UUID tenant, JsonNode payload) {
        UUID id = canonicalId(payload);
        JsonNode attributes = payload.get("attributes");
        Set<UUID> references = references(payload);
        boolean written = graph.mergeNodeIfNewer(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, id, version(payload),
                Map.of("region", required(attributes, "region"), "vehicleCanonicalId", required(attributes, "vehicleCanonicalId"),
                        "artifactIds", references.stream().map(UUID::toString).sorted().toList()));
        Set<UUID> effective = references;
        if (!written) {
            Object stored = graph.find(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, id).orElseThrow().properties().get("artifactIds");
            effective = new LinkedHashSet<>();
            for (Object o : (List<?>) stored) {
                effective.add(UUID.fromString(String.valueOf(o)));
            }
        }
        link(tenant, DependencyGraph.CONFIGURATION_SNAPSHOT, id, DependencyGraph.DEPENDS_ON, DependencyGraph.FIRMWARE_VERSION, effective);
    }

    // ------------------------------------------------------------------ held events

    /** Applies the held snapshots that waited for this artifact and now have every referent. */
    private void releaseWaiting(Connection connection, UUID tenant, UUID artifact) throws SQLException {
        for (HeldIdentityEvents.Held h : held.waitingFor(connection, tenant, artifact)) {
            retry(connection, tenant, h);
        }
    }

    /**
     * Tries a held snapshot again. Returns true, and removes it from the buffer, when every referenced artifact is now in the graph and the
     * snapshot was applied; otherwise records the artifacts still missing and returns false.
     */
    boolean retry(Connection connection, UUID tenant, HeldIdentityEvents.Held h) throws SQLException {
        JsonNode payload = MAPPER.readTree(h.envelopeJson()).get("payload");
        List<UUID> missing = missing(tenant, references(payload));
        if (!missing.isEmpty()) {
            held.updateMissing(connection, tenant, h.id(), missing);
            return false;
        }
        applySnapshot(tenant, payload);
        held.delete(connection, tenant, h.id());
        return true;
    }

    // ------------------------------------------------------------------ helpers

    /** Replaces the node's relationships of this type to this label with exactly {@code targets}. */
    private void link(UUID tenant, String fromLabel, UUID from, String type, String toLabel, Set<UUID> targets) {
        for (UUID to : targets) {
            if (!graph.mergeRelationship(tenant, fromLabel, from, type, toLabel, to)) {
                throw new IllegalStateException("cannot link " + fromLabel + " " + from + " to " + toLabel + " " + to + ": a node is missing");
            }
        }
        graph.retainRelationships(tenant, fromLabel, from, type, toLabel, targets);
    }

    private List<UUID> missing(UUID tenant, Set<UUID> references) {
        List<UUID> out = new ArrayList<>();
        for (UUID ref : references) {
            if (graph.find(tenant, DependencyGraph.FIRMWARE_VERSION, ref).isEmpty()) {
                out.add(ref);
            }
        }
        return out;
    }

    private static Set<UUID> references(JsonNode payload) {
        Set<UUID> out = new LinkedHashSet<>();
        JsonNode ids = payload.get("attributes").get("softwareArtifactCanonicalIds");
        if (ids == null || !ids.isArray() || ids.isEmpty()) {
            throw new IllegalArgumentException("a configuration-snapshot event without its softwareArtifactCanonicalIds");
        }
        ids.forEach(n -> out.add(UUID.fromString(n.asString())));
        return out;
    }

    private static UUID canonicalId(JsonNode payload) {
        return UUID.fromString(payload.get("canonicalId").asString());
    }

    private static int version(JsonNode payload) {
        return payload.get("entityVersion").asInt();
    }

    private static String required(JsonNode attributes, String field) {
        JsonNode value = attributes == null ? null : attributes.get(field);
        if (value == null || !value.isString() || value.asString().isBlank()) {
            throw new IllegalArgumentException("an identity event without its " + field);
        }
        return value.asString();
    }
}
