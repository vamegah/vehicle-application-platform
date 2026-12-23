package com.autoreliance.configurationassurance.validation;

import com.autoreliance.configurationassurance.rules.RuleInput;
import com.autoreliance.inbox.EventHandler;
import com.autoreliance.inbox.InboundEvent;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * The handler of group {@value #GROUP} on {@value #TOPIC} (task 10.2, Req 7.1): keeps this context's copy of each configuration snapshot
 * and validates the snapshot when a newer version arrives (trigger {@code snapshot-created} or {@code snapshot-updated}, from the event's
 * {@code change}). Other entity types, and a version not higher than the stored one, change nothing and validate nothing. It runs in the
 * inbox transaction, so the snapshot, the result, and its event commit together.
 */
public final class SnapshotIdentityHandler implements EventHandler {

    public static final String GROUP = "configuration-assurance-identity";
    public static final String TOPIC = "vehicle.identity.resolved";

    private final SnapshotValidator validator;

    public SnapshotIdentityHandler(SnapshotValidator validator) {
        this.validator = validator;
    }

    @Override
    public void handle(Connection connection, InboundEvent event) throws SQLException {
        JsonNode payload = event.envelope().get("payload");
        if (!"configuration-snapshot".equals(payload.get("entityType").asString())) {
            return;
        }
        JsonNode attributes = payload.get("attributes");
        List<UUID> artifacts = new ArrayList<>();
        attributes.get("softwareArtifactCanonicalIds").forEach(n -> artifacts.add(UUID.fromString(n.asString())));
        RuleInput.Snapshot snapshot = new RuleInput.Snapshot(UUID.fromString(payload.get("canonicalId").asString()), attributes.get("region").asString(),
                artifacts);
        boolean newer = ValidationStore.upsertSnapshot(connection, event.tenantId(), snapshot, payload.get("entityVersion").asInt(),
                UUID.fromString(attributes.get("vehicleCanonicalId").asString()));
        if (!newer) {
            return;
        }
        boolean created = "created".equals(payload.path("change").asString(""));
        validator.validate(connection, event.tenantId(), event.eventId(), snapshot, ValidationStore.Trigger.snapshot(created), event.trace());
    }
}
