package com.autoreliance.legacyintegration.connector;
// Feature: autoreliance-phase1-foundation-release-wedge, Property 7: Connector restart produces no duplicates
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.inspection;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.material;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.purchaseOrder;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.workOrder;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AclMapper;
import com.autoreliance.legacyintegration.acl.AntiCorruptionLayer;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
/**
 * Task 7.4 property test (jqwik, 100 tries), Property 7: a connector run interrupted after some batches were checkpointed and then restarted
 * until it completes publishes exactly what an uninterrupted run publishes, with no duplicates (Req 3.3). Each try draws 1 to 30 FICTIONAL
 * legacy records of the four ERP and MES kinds from a small key pool (so the same record recurs, with the same or changed content), some of
 * them invalid, a batch size of 1 to 7, and 1 to 4 interruptions at batch positions. An interruption is either a connection failure that
 * outlasts the retries (the run fails between batches) or a crash inside the batch transaction after some of the batch's records were already
 * written (a poison record whose mapper throws: the partial batch and its checkpoint must roll back). The connector is restarted until a run
 * completes. Two fresh tenants per try, one uninterrupted and one interrupted, on the real runner, ACL, publisher, checkpoint store, and outbox
 * of the bootstrapped PostgreSQL Testcontainer, with a fixed clock: the published (eventType, naturalKey, contentHash, payload) sets are equal,
 * the interrupted tenant has no duplicate (topic, naturalKey, contentHash) and no repeated eventId, the final checkpoints are equal, and
 * every run, failed or not, has its one audit event. All data is fictional.
 */
class ConnectorRestartPropertyTest {
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final String POISON = "test.poison";
    static HikariDataSource dataSource;
    static synchronized HikariDataSource dataSource() {
        if (dataSource == null) {
            BootstrappedPostgres pg = BootstrappedPostgres.shared();
            HikariDataSource ds = new HikariDataSource();
            ds.setJdbcUrl(pg.jdbcUrl());
            ds.setUsername(SCHEMA);
            ds.setPassword(pg.credentialFor(SCHEMA));
            ds.setSchema(SCHEMA);
            ds.setMaximumPoolSize(4);
            new LegacyIntegrationPersistence().legacyIntegrationFlyway(ds).migrate();
            dataSource = ds;
        }
        return dataSource;
    }
    @AfterContainer
    static void close() {
        if (dataSource != null) {
            dataSource.close();
        }
    }
    /** The ACL of the run plus one mapper whose kind always throws: a crash in the middle of a batch transaction. */
    static AntiCorruptionLayer acl() {
        List<AclMapper> mappers = new ArrayList<>(AntiCorruptionLayer.MAPPERS);
        mappers.add(new AclMapper() {
            @Override
            public String topic() {
                return "none";
            }
            @Override
            public Set<String> kinds() {
                return Set.of(POISON);
            }
            @Override
            public Mapped map(LegacyRecord record) {
                throw new IllegalStateException("simulated crash inside the batch transaction");
            }
        });
        return new AntiCorruptionLayer(mappers);
    }
    static ConnectorRunner runner() {
        return new ConnectorRunner(dataSource(), acl(), (tenant, connector) -> ConnectorCredential.NONE,
                new Backoff(Duration.ofMillis(1), Duration.ofMillis(1), 2, d -> { }), Clock.fixed(Instant.parse("2026-11-02T09:00:05.000Z"), ZoneOffset.UTC));
    }
    enum Kind { CONNECTION, CRASH }
    record Interruption(int batch, Kind kind, int position) {
    }
    record Plan(List<LegacyRecord> records, int batchSize, List<Interruption> interruptions) {
    }
    /** A connector over a fixed record list; the checkpoint is the index of the next record. Each interruption fires once. */
    static final class RestartableConnector implements Connector {
        final List<LegacyRecord> records;
        final int batchSize;
        final List<Interruption> pending;
        boolean failingThisRun;
        int fired;
        RestartableConnector(Plan plan) {
            this.records = plan.records();
            this.batchSize = plan.batchSize();
            this.pending = new ArrayList<>(plan.interruptions());
        }
        @Override
        public String name() {
            return "restart-fake";
        }
        @Override
        public boolean sourceProvidesVersions() {
            return false;
        }
        @Override
        public boolean needsCredential() {
            return false;
        }
        @Override
        public void configure(Map<String, String> settings) {
        }
        @Override
        public void testConnection(ConnectorCredential credential) {
            failingThisRun = false; // a new run: the connection is back
        }
        @Override
        public Batch extract(String tenantId, ConnectorCredential credential, String checkpoint) throws ConnectionFailure {
            int from = checkpoint == null ? 0 : Integer.parseInt(checkpoint);
            int batch = from / batchSize;
            if (failingThisRun) {
                throw new ConnectionFailure("the fictional source went away");
            }
            Optional<Interruption> due = pending.stream().filter(i -> i.batch() == batch).findFirst();
            List<LegacyRecord> page = new ArrayList<>(records.subList(Math.min(from, records.size()), Math.min(from + batchSize, records.size())));
            if (due.isPresent()) {
                pending.remove(due.get());
                fired++;
                if (due.get().kind() == Kind.CONNECTION) {
                    failingThisRun = true;
                    throw new ConnectionFailure("the fictional source went away");
                }
                page.add(Math.min(due.get().position(), page.size()), LegacyRecord.of("FICTIONAL-SRC", POISON, Map.of()));
            }
            int next = Math.min(from + batchSize, records.size());
            return new Batch(page, Integer.toString(next), next >= records.size());
        }
    }
    @Provide
    Arbitrary<Plan> plans() {
        Arbitrary<LegacyRecord> record = Combinators.combine(Arbitraries.integers().between(0, 3), Arbitraries.integers().between(1, 4),
                Arbitraries.integers().between(0, 2), Arbitraries.integers().between(0, 9)).as((kind, key, variant, invalid) -> {
                    String id = "FICT-P7-" + key;
                    String desc = "FICTIONAL variant " + variant;
                    if (invalid == 0) {
                        return material(id, "PLANT_CD", " ");
                    }
                    return switch (kind) {
                        case 0 -> material(id, "MAT_DESC", desc);
                        case 1 -> purchaseOrder(id, "VENDOR_NO", "FICT-V-" + variant);
                        case 2 -> workOrder(id, "WO_STATUS", List.of("REL", "INP", "CMP").get(variant));
                        default -> inspection(id, "STATION_ID", "FICT-ST-" + variant);
                    };
                });
        return Arbitraries.integers().between(1, 7).flatMap(size -> record.list().ofMinSize(1).ofMaxSize(30).flatMap(records -> {
            int batches = (records.size() + size - 1) / size;
            Arbitrary<Interruption> interruption = Combinators.combine(Arbitraries.integers().between(0, batches - 1), Arbitraries.of(Kind.values()),
                    Arbitraries.integers().between(0, size)).as(Interruption::new);
            return interruption.list().ofMinSize(1).ofMaxSize(4).map(list -> new Plan(records, size, list));
        }));
    }
    record Published(String eventType, String naturalKey, String contentHash, String payload) {
    }
    static List<Object[]> outbox(String tenant) throws SQLException {
        return new TenantTransactions(dataSource()).inTenant(tenant, c -> {
            List<Object[]> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT event_type, payload->>'naturalKey', payload->>'contentHash', (payload->'payload')::text, "
                    + "id::text, payload->'payload'->>'action' FROM " + SCHEMA + ".outbox ORDER BY created_at, id"); ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new Object[] {rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5), rs.getString(6)});
                }
            }
            return out;
        });
    }
    static Set<Published> sourceEvents(List<Object[]> rows) {
        Set<Published> out = new HashSet<>();
        for (Object[] r : rows) {
            if (!"audit.event.recorded".equals(r[0])) {
                out.add(new Published((String) r[0], (String) r[1], (String) r[2], (String) r[3]));
            }
        }
        return out;
    }
    static String checkpoint(String tenant) throws SQLException {
        return new TenantTransactions(dataSource()).inTenant(tenant, c -> new CheckpointStore().read(c, tenant, "restart-fake"));
    }
    @Property(tries = 100, seed = "7")
    void anInterruptedAndRestartedRunPublishesWhatAnUninterruptedRunPublishesWithNoDuplicates(@ForAll("plans") Plan plan) throws SQLException {
        String baseline = UUID.randomUUID().toString();
        String interrupted = UUID.randomUUID().toString();
        ConnectorRunner runner = runner();
        RunSummary clean = runner.trigger(new RestartableConnector(new Plan(plan.records(), plan.batchSize(), List.of())), baseline).orElseThrow();
        assertThat(clean.outcome()).isNotEqualTo(RunSummary.Outcome.FAILED);
        RestartableConnector connector = new RestartableConnector(plan);
        List<RunSummary> runs = new ArrayList<>();
        for (int attempt = 0; attempt < 10; attempt++) {
            RunSummary run = runner.trigger(connector, interrupted).orElseThrow();
            runs.add(run);
            if (run.outcome() != RunSummary.Outcome.FAILED) {
                break;
            }
        }
        assertThat(runs.get(runs.size() - 1).outcome()).as("the restarts complete").isNotEqualTo(RunSummary.Outcome.FAILED);
        assertThat(runs.stream().filter(r -> r.outcome() == RunSummary.Outcome.FAILED).count()).isEqualTo(connector.fired);
        List<Object[]> expected = outbox(baseline);
        List<Object[]> actual = outbox(interrupted);
        assertThat(sourceEvents(actual)).as("the same events as an uninterrupted run").isEqualTo(sourceEvents(expected));
        List<Object[]> actualSource = actual.stream().filter(r -> !"audit.event.recorded".equals(r[0])).toList();
        assertThat(actualSource.stream().map(r -> r[0] + "|" + r[1] + "|" + r[2]).distinct().count()).as("no duplicate").isEqualTo(actualSource.size());
        assertThat(actual.stream().map(r -> (String) r[4]).distinct().count()).as("no repeated eventId").isEqualTo(actual.size());
        assertThat(checkpoint(interrupted)).isEqualTo(checkpoint(baseline));
        Map<String, Long> audits = new TreeMap<>();
        for (Object[] r : actual) {
            if ("audit.event.recorded".equals(r[0])) {
                audits.merge((String) r[5], 1L, Long::sum);
            }
        }
        assertThat(audits).as("one completion audit event per run").isEqualTo(Map.of("connector-run.completed", (long) runs.size()));
        assertThat(runs.stream().mapToLong(RunSummary::published).sum())
                .as("every published event was counted by the run that committed it").isEqualTo(actualSource.size());
    }
}
