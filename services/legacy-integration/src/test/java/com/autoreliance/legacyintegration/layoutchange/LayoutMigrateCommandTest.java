package com.autoreliance.legacyintegration.layoutchange;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.ObjectInfo;
import com.autoreliance.legacyintegration.storage.ObjectKeys;
import com.autoreliance.legacyintegration.storage.ObjectLocation;
import com.autoreliance.legacyintegration.storage.S3StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.16: the {@code layout-migrate} entry point against Garage (Testcontainers, the digest-pinned compose image) and PostgreSQL. With
 * objects under the tenant's old (shared) layout and new (dedicated) layout, the command exits 2 with the not-implemented message, leaves
 * both layouts byte-identical (same keys, SHA-256, sizes, and modification times), and records exactly one
 * {@code storage.layout-change-refused} event, valid against the audit-sink schema. Invalid arguments exit 2 with no event; a refusal that
 * cannot be audited exits 1. All tenants and contents are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class LayoutMigrateCommandTest {
    static final UUID T = UUID.fromString("5e1f0c2a-7b3d-4e8f-9a6b-1c2d3e4f5a6b");
    static final String ENV = "ci";
    static GarageTestStore garage;
    static StorageCredentials key;
    static HikariDataSource contextDs;
    @TempDir
    Path dir;
    @BeforeAll
    static void start() throws Exception {
        garage = GarageTestStore.start();
        key = garage.createKey("legacy-integration-migrate");
        garage.bucketsFor("legacy-integration-migrate", "autoreliance-raw-ci", "autoreliance-text-ci", "autoreliance-raw-ci-" + T,
                "autoreliance-text-ci-" + T);
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        contextDs = new HikariDataSource();
        contextDs.setJdbcUrl(pg.jdbcUrl());
        contextDs.setUsername(LegacyIntegrationPersistence.SCHEMA);
        contextDs.setPassword(pg.credentialFor(LegacyIntegrationPersistence.SCHEMA));
        contextDs.setSchema(LegacyIntegrationPersistence.SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(contextDs).migrate();
    }
    @AfterAll
    static void stop() {
        if (contextDs != null) {
            contextDs.close();
        }
        if (garage != null) {
            garage.close();
        }
    }
    static S3StorageProvider adapter(boolean dedicated) {
        LayoutResolver layouts = new LayoutResolver(ENV, List.of(T), t -> dedicated ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated",
                "storage.layout.reason", "physical-isolation", "storage.layout.approval-ref", "DEC-2026-12-15-fictional-migrate",
                "storage.layout.approved-at", "2026-12-15"), 2) : null, Clock.systemUTC());
        return new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, garage.settings(), layouts, t -> key);
    }
    /** Every object of the layout, by bucket and key: SHA-256 of the bytes read back, size, and modification time. */
    Map<String, String> snapshot(S3StorageProvider adapter) throws Exception {
        Map<String, String> out = new TreeMap<>();
        for (BucketRole role : BucketRole.values()) {
            for (ObjectInfo o : adapter.listOlderThan(T, role, Instant.parse("2999-01-01T00:00:00Z"))) {
                ObjectInfo head = adapter.head(T, role, o.location()).orElseThrow();
                Path read = dir.resolve("read-" + UUID.randomUUID());
                adapter.get(T, role, o.location(), read, head.sha256());
                out.put(o.location().uri(), sha(Files.readAllBytes(read)) + " " + o.size() + " " + o.lastModified());
            }
        }
        return out;
    }
    void put(S3StorageProvider adapter, BucketRole role, String content) throws Exception {
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        String sha = sha(bytes);
        UUID doc = UUID.randomUUID();
        ObjectLocation l = adapter.locate(T, role, role == BucketRole.RAW ? ObjectKeys.raw(T, doc, sha) : ObjectKeys.text(T, doc, sha));
        adapter.put(T, role, l, Files.write(dir.resolve("in-" + UUID.randomUUID()), bytes), sha);
    }
    List<JsonNode> events(UUID tenant) throws Exception {
        return new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            List<JsonNode> out = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("SELECT payload::text FROM legacy_integration.outbox WHERE tenant_id = ? "
                    + "AND event_type = 'audit.event.recorded' AND payload->'payload'->>'action' = ?")) {
                ps.setObject(1, tenant);
                ps.setString(2, OutboxLayoutChangeAudit.ACTION);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(JsonMapper.builder().build().readTree(rs.getString(1)));
                    }
                }
            }
            return out;
        });
    }
    record Run(int exit, String out, String err) {
    }
    static Run migrate(String[] args, boolean auditDown) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exit = LayoutMigrateCommand.run(args, name -> null, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8), e -> {
                    if (auditDown) {
                        throw new IllegalStateException("the database is down (fictional)");
                    }
                    HikariDataSource ds = new HikariDataSource();
                    ds.setJdbcUrl(contextDs.getJdbcUrl());
                    ds.setUsername(contextDs.getUsername());
                    ds.setPassword(contextDs.getPassword());
                    ds.setSchema(LegacyIntegrationPersistence.SCHEMA);
                    ds.setMaximumPoolSize(1);
                    return ds;
                });
        return new Run(exit, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }
    @Test
    void theJobRefusesLeavesBothLayoutsByteIdenticalAndRecordsOneAuditEvent() throws Exception {
        try (S3StorageProvider old = adapter(false); S3StorageProvider dedicated = adapter(true)) {
            put(old, BucketRole.RAW, "FICTIONAL old raw object");
            put(old, BucketRole.TEXT, "FICTIONAL old text object");
            put(dedicated, BucketRole.RAW, "FICTIONAL new raw object");
            Map<String, String> oldBefore = snapshot(old);
            Map<String, String> newBefore = snapshot(dedicated);
            assertThat(oldBefore).hasSize(2);
            assertThat(newBefore).hasSize(1);
            int before = events(T).size();
            Run run = migrate(new String[] {"--tenant", T.toString(), "--operator", "fictional-operator@example.invalid"}, false);
            assertThat(run.exit()).isEqualTo(LayoutMigrateCommand.REFUSED);
            assertThat(run.err()).contains("NOT_IMPLEMENTED_IN_PHASE_1", T.toString(), LayoutMigrateCommand.MESSAGE, "ADR-022");
            assertThat(snapshot(old)).as("the old layout is byte-identical").isEqualTo(oldBefore);
            assertThat(snapshot(dedicated)).as("the new layout is byte-identical").isEqualTo(newBefore);
            List<JsonNode> events = events(T);
            assertThat(events).hasSize(before + 1);
            JsonNode event = events.get(events.size() - 1);
            EventValidator.validateOutbound(event);
            JsonNode d = event.get("payload").get("details");
            assertThat(d.get("code").asString()).isEqualTo(LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1);
            assertThat(d.get("operation").asString()).isEqualTo("layout-migrate");
        }
    }
    @Test
    void invalidArgumentsExit2WithNoEventAndAnUnauditableRefusalExits1() throws Exception {
        UUID other = UUID.randomUUID();
        for (String[] args : new String[][] {{}, {"--tenant", other.toString()}, {"--tenant", other.toString().toUpperCase(), "--operator", "x"},
                {"--tenant", other.toString(), "--operator", "x", "--copy"}}) {
            Run r = migrate(args, false);
            assertThat(r.exit()).isEqualTo(LayoutMigrateCommand.REFUSED);
            assertThat(r.err()).contains("INVALID_ARGUMENTS");
        }
        assertThat(events(other)).isEmpty();
        Run down = migrate(new String[] {"--tenant", other.toString(), "--operator", "x"}, true);
        assertThat(down.exit()).isEqualTo(LayoutMigrateCommand.FAILED);
        assertThat(down.err()).contains("could not be audited");
    }
    static String sha(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
