package com.autoreliance.configurationassurance.validation;

import com.autoreliance.configurationassurance.rules.RuleInput;
import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboundEvent;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

/**
 * The handler of group {@value #GROUP} on {@value #TOPIC} (task 10.2, Req 7.1): validates every configuration snapshot the impact lists as
 * affected (trigger {@code impact-computed}, with the impact result and firmware change). A listed snapshot this context has not stored yet
 * is logged and skipped (decided by the user on 2026-12-24): its own identity event validates it when it arrives. It runs in the inbox
 * transaction, so the results and their events commit together.
 */
public final class ImpactHandler implements EventHandler {

    public static final String GROUP = "configuration-assurance-impact";
    public static final String TOPIC = "dependency.impact.computed";
    private static final Logger LOG = LoggerFactory.getLogger(ImpactHandler.class);

    private final SnapshotValidator validator;

    public ImpactHandler(SnapshotValidator validator) {
        this.validator = validator;
    }

    @Override
    public void handle(Connection connection, InboundEvent event) throws SQLException {
        JsonNode payload = event.envelope().get("payload");
        TreeSet<String> snapshots = new TreeSet<>();
        for (JsonNode a : payload.get("affected")) {
            if ("configuration-snapshot".equals(a.get("entityType").asString())) {
                snapshots.add(a.get("canonicalId").asString());
            }
        }
        ValidationStore.Trigger trigger = ValidationStore.Trigger.impact(UUID.fromString(payload.get("impactResultId").asString()),
                UUID.fromString(payload.get("firmwareChangeId").asString()));
        for (String id : snapshots) {
            Optional<RuleInput.Snapshot> snapshot = ValidationStore.findSnapshot(connection, event.tenantId(), UUID.fromString(id));
            if (snapshot.isEmpty()) {
                LOG.info("impact {} lists snapshot {}, which this context has not stored yet; it is validated when its identity event arrives",
                        trigger.impactResultId(), id);
                continue;
            }
            validator.validate(connection, event.tenantId(), event.eventId(), snapshot.get(), trigger, event.trace());
        }
    }
}
