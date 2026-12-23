package com.autoreliance.configurationassurance.validation;

import com.autoreliance.configurationassurance.ConfigurationAssurancePersistence;
import com.autoreliance.configurationassurance.rules.RuleEngine;
import com.autoreliance.configurationassurance.rules.RuleInput;
import com.autoreliance.configurationassurance.rules.RuleSet;
import com.autoreliance.contracts.integration.v1.GetSnapshotGraphFactsRequest;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.graphfacts.GraphFactsClient;
import com.autoreliance.outbox.OutboxWriter;
import io.grpc.StatusRuntimeException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates one snapshot (task 10.2, Req 7.1 to 7.5, 7.8, 7.11): reads its graph facts through {@link GraphFactsClient} (never the Dependency_Graph store directly), runs
 * the tenant's active rule set, and in the caller's transaction activates that rule set version, stores the result with the version, and
 * writes {@code config.validation.completed} to the outbox. When the facts cannot be obtained (any error of the client, including the
 * contract's statuses), every rule is not-evaluable with the reason as missing data; nothing is guessed. A result that already exists for
 * the same inbound event is left as it is and nothing is published again.
 */
public final class SnapshotValidator {

    private static final Logger LOG = LoggerFactory.getLogger(SnapshotValidator.class);
    private final GraphFactsClient graphFacts;
    private final Function<UUID, Set<String>> disabledRules;
    private final OutboxWriter outbox = new OutboxWriter(ConfigurationAssurancePersistence.SCHEMA);
    private final Supplier<Instant> clock;

    public SnapshotValidator(GraphFactsClient graphFacts, Function<UUID, Set<String>> disabledRules) {
        this(graphFacts, disabledRules, () -> Instant.now().truncatedTo(ChronoUnit.MILLIS));
    }

    public SnapshotValidator(GraphFactsClient graphFacts, Function<UUID, Set<String>> disabledRules, Supplier<Instant> clock) {
        this.graphFacts = graphFacts;
        this.disabledRules = disabledRules;
        this.clock = clock;
    }

    /** The tenant's effective rule set now. */
    public RuleSet ruleSet(UUID tenant) {
        return RuleSet.effective(disabledRules.apply(tenant));
    }

    /** Validates the snapshot for the inbound event {@code eventId}; returns the evaluation, or null when it was already stored. */
    public RuleEngine.Evaluation validate(Connection c, UUID tenant, UUID eventId, RuleInput.Snapshot snapshot, ValidationStore.Trigger trigger,
            TraceContext trace) throws SQLException {
        RuleSet ruleSet = ruleSet(tenant);
        RuleEngine.Evaluation evaluation = RuleEngine.evaluate(input(tenant, snapshot), ruleSet);
        UUID resultId = ValidationStore.resultId(tenant, eventId, snapshot.canonicalId());
        Instant at = clock.get();
        ValidationStore.activate(c, tenant, ruleSet);
        if (!ValidationStore.store(c, tenant, resultId, snapshot.canonicalId(), evaluation, at)) {
            return null;
        }
        outbox.write(c, ValidationStore.completedEvent(tenant, resultId, snapshot.canonicalId(), evaluation, trigger, at), trace);
        return evaluation;
    }

    /** The rule input: the snapshot with its graph facts, or without them and the reason. */
    RuleInput input(UUID tenant, RuleInput.Snapshot snapshot) {
        GetSnapshotGraphFactsRequest request = GetSnapshotGraphFactsRequest.newBuilder().setTenantId(tenant.toString())
                .setSnapshotCanonicalId(snapshot.canonicalId().toString()).build();
        try {
            return RuleInput.withFacts(snapshot, RuleInput.Facts.of(graphFacts.getSnapshotGraphFacts(request)));
        } catch (StatusRuntimeException e) {
            return RuleInput.withoutFacts(snapshot, "graph facts unavailable (" + e.getStatus().getCode() + ")");
        } catch (RuntimeException e) {
            LOG.warn("graph facts call failed for snapshot {} ({})", snapshot.canonicalId(), e.getClass().getSimpleName());
            return RuleInput.withoutFacts(snapshot, "graph facts unavailable (" + e.getClass().getSimpleName() + ")");
        }
    }
}
