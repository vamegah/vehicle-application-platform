package com.autoreliance.integrationintelligence.graph;

import com.autoreliance.tenancy.graph.GraphVocabulary;
import java.util.List;
import java.util.Set;

/**
 * The Dependency_Graph model of the design (data model "Dependency Graph (Neo4j, integration-intelligence)", task 9.1): six node labels,
 * each node with {@code canonicalId}, {@code tenantId}, and {@code version}, plus the tenant label {@code Tenant_<id>} that the tenant-scoped
 * builder adds; four relationship types. This vocabulary is the allow-list the builder accepts, so no other label or type reaches a query.
 */
public final class DependencyGraph {
    public static final String ECU = "Ecu";
    public static final String FIRMWARE_VERSION = "FirmwareVersion";
    public static final String CALIBRATION_FILE = "CalibrationFile";
    public static final String SENSOR = "Sensor";
    public static final String CLOUD_SERVICE = "CloudService";
    /** Task 9.2 (decided by the user on 2026-12-21): a Canonical_Configuration_Snapshot, which DEPENDS_ON the firmware versions it installs. */
    public static final String CONFIGURATION_SNAPSHOT = "ConfigurationSnapshot";
    /** Ordered, so the schema statements and their names are stable. */
    public static final List<String> LABELS = List.of(ECU, FIRMWARE_VERSION, CALIBRATION_FILE, SENSOR, CLOUD_SERVICE, CONFIGURATION_SNAPSHOT);

    public static final String DEPENDS_ON = "DEPENDS_ON";
    public static final String COMMUNICATES_WITH = "COMMUNICATES_WITH";
    public static final String CALIBRATED_BY = "CALIBRATED_BY";
    public static final String INSTALLED_ON = "INSTALLED_ON";
    public static final Set<String> RELATIONSHIP_TYPES = Set.of(DEPENDS_ON, COMMUNICATES_WITH, CALIBRATED_BY, INSTALLED_ON);

    /** The node property that identifies a node within its tenant and label. */
    public static final String CANONICAL_ID = "canonicalId";
    /** The node property that holds the entity version of the last applied identity event (task 9.2). */
    public static final String VERSION = "version";

    public static final GraphVocabulary VOCABULARY = GraphVocabulary.of(Set.copyOf(LABELS), RELATIONSHIP_TYPES);

    private DependencyGraph() {
    }
}
