package com.autoreliance.integrationintelligence.impact;

import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.outbox.OutboxWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;
import tools.jackson.databind.JsonNode;

/**
 * The handler of group {@value #GROUP} on {@value #TOPIC} (task 9.4, Req 5.2, 5.3, 5.7): runs the Impact_Analyzer for the changed artifact,
 * stores the result, marks the change computed, and writes {@code dependency.impact.computed} to the outbox, all in the inbox transaction,
 * so the result and its event commit together. When the artifact is no longer in the Dependency_Graph the change is marked
 * {@code artifact-not-found} and no event is written. A change this context has not recorded (a future connector-detected change) is
 * recorded from the event first. A result that already exists is left as it is, and nothing is published again.
 */
public final class ImpactProjection implements EventHandler {

    public static final String GROUP = "integration-intelligence-change";
    public static final String TOPIC = "firmware.change.committed";

    private final ImpactAnalyzer analyzer;
    private final OutboxWriter outbox = new OutboxWriter(IntegrationIntelligencePersistence.SCHEMA);
    private final Supplier<Instant> clock;

    public ImpactProjection(ImpactAnalyzer analyzer) {
        this(analyzer, FirmwareChanges::now);
    }

    ImpactProjection(ImpactAnalyzer analyzer, Supplier<Instant> clock) {
        this.analyzer = analyzer;
        this.clock = clock;
    }

    @Override
    public void handle(Connection connection, InboundEvent event) throws SQLException {
        UUID tenant = event.tenantId();
        JsonNode payload = event.envelope().get("payload");
        FirmwareChanges.Change change = FirmwareChanges.fromEvent(payload);
        FirmwareChanges.insert(connection, tenant, change, true);
        ImpactAnalyzer.Result result = analyzer.analyze(tenant, change.artifactCanonicalId());
        if (!result.found()) {
            FirmwareChanges.setImpactStatus(connection, tenant, change.id(), "artifact-not-found");
            return;
        }
        Instant computedAt = clock.get();
        if (!FirmwareChanges.storeImpact(connection, tenant, change.id(), result, computedAt)) {
            return;
        }
        FirmwareChanges.setImpactStatus(connection, tenant, change.id(), "computed");
        outbox.write(connection, FirmwareChanges.impactEvent(tenant, change.id(), change.artifactCanonicalId(), result, computedAt), event.trace());
    }
}
