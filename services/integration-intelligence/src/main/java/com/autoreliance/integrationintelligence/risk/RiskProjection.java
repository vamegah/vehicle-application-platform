package com.autoreliance.integrationintelligence.risk;

import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboundEvent;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.impact.FirmwareChanges;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Affected;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Input;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Score;
import com.autoreliance.outbox.OutboxWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The handler of group {@value #GROUP} on {@value #TOPIC} (task 9.9, Req 6.1 to 6.6, 18.1, 18.4, 18.5, 18.7): scores the firmware change
 * with {@link IntegrationRiskModel} from the impact's affected entities and the tenant's defect history, stores the score with its model
 * version, and writes {@code integration.risk.scored} to the outbox, all in the inbox transaction. A change that already has a score is left
 * as it is, and nothing is published again. A score without a citation is never stored or published: it is discarded and an
 * {@code audit.event.recorded} event (action {@value #DISCARDED}, result failure) is written instead (Req 18.5). This is the only risk
 * topic the context publishes.
 */
public final class RiskProjection implements EventHandler {

    public static final String GROUP = "integration-intelligence-impact";
    public static final String TOPIC = "dependency.impact.computed";
    public static final String DISCARDED = "risk-score.discarded";
    private static final Logger LOG = LoggerFactory.getLogger(RiskProjection.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final OutboxWriter outbox = new OutboxWriter(IntegrationIntelligencePersistence.SCHEMA);
    private final Function<Input, Score> model;
    private final Supplier<Instant> clock;

    public RiskProjection() {
        this(IntegrationRiskModel::score, FirmwareChanges::now);
    }

    RiskProjection(Function<Input, Score> model, Supplier<Instant> clock) {
        this.model = model;
        this.clock = clock;
    }

    @Override
    public void handle(Connection connection, InboundEvent event) throws SQLException {
        UUID tenant = event.tenantId();
        JsonNode payload = event.envelope().get("payload");
        UUID change = UUID.fromString(payload.get("firmwareChangeId").asString());
        UUID artifact = UUID.fromString(payload.get("changedArtifactCanonicalId").asString());
        List<Affected> affected = new ArrayList<>();
        List<UUID> ids = new ArrayList<>(List.of(artifact));
        for (JsonNode a : payload.get("affected")) {
            UUID id = UUID.fromString(a.get("canonicalId").asString());
            affected.add(new Affected(id, a.get("entityType").asString(), a.get("depth").asInt()));
            ids.add(id);
        }
        Optional<java.util.Map<UUID, Integer>> defects = RiskScores.defects(connection, tenant, ids);
        Score score = model.apply(new Input(artifact, List.copyOf(affected), defects));
        Instant computedAt = clock.get();
        if (score.citations() == null || score.citations().isEmpty()) {
            LOG.warn("a risk score for firmware change {} had no citation and was discarded", change);
            outbox.write(connection, discarded(tenant, change, computedAt, event.trace()), event.trace());
            return;
        }
        if (!RiskScores.store(connection, tenant, change, artifact, score, computedAt)) {
            return;
        }
        outbox.write(connection, RiskScores.scoredEvent(tenant, change, artifact, score, computedAt), event.trace());
    }

    private static ObjectNode discarded(UUID tenant, UUID change, Instant at, TraceContext trace) {
        String now = FirmwareChanges.timestamp(at);
        ObjectNode details = JSON.createObjectNode();
        details.put("reason", "the risk score had no supporting citation");
        details.put("modelVersion", IntegrationRiskModel.MODEL_VERSION);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("sourceContext", "integration-intelligence");
        payload.putObject("actor").put("type", "service").put("id", "integration-intelligence");
        payload.put("action", DISCARDED);
        payload.put("resourceType", "firmware-change");
        payload.put("resourceId", change.toString());
        payload.put("result", "failure");
        payload.put("occurredAt", now);
        payload.put("traceId", trace.traceparent().substring(3, 35));
        payload.set("details", details);
        ObjectNode e = JSON.createObjectNode();
        e.put("eventId", UUID.randomUUID().toString());
        e.put("eventType", "audit.event.recorded");
        e.put("version", 1);
        e.put("tenantId", tenant.toString());
        e.put("occurredAt", now);
        e.set("payload", payload);
        return e;
    }
}
