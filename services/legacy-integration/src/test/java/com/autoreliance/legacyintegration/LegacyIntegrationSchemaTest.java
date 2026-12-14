package com.autoreliance.legacyintegration;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
/**
 * Task 7.1 schema tests on the bootstrapped PostgreSQL Testcontainer (platform/postgres/bootstrap): the context's own Flyway run, as the
 * {@code legacy_integration} role, applies V1 to V3 to an empty schema; every table has forced row-level security and tenant A cannot read
 * tenant B's rows; the role cannot use the {@code data_readiness} schema (or any other context's); no column is {@code bytea}, {@code oid},
 * or {@code lo} and no large object exists (ADR-012); and the CHECK constraints of the object keys, buckets, hashes, and extraction states
 * reject bad rows. All data is fictional.
 */
class LegacyIntegrationSchemaTest {
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final String TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final String TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    static final String H1 = "1".repeat(64);
    static final String H2 = "2".repeat(64);
    static final Set<String> TABLES = Set.of("outbox", "connector_checkpoint", "connector_run", "document", "document_extraction",
            "source_record_published", "inbox_event", "identity_software_artifact", "test_result_published", "test_result_pending",
            // Task 7.12b: the dedicated-bucket provisioning record (V10).
            "storage_provisioning");
    // Task 7.3a: the FICTIONAL seed source tables of the Sample_Connector (V4).
    static final Set<String> SEED_TABLES = Set.of("seed_erp_material", "seed_erp_vendor", "seed_erp_purchase_order", "seed_erp_purchase_order_item",
            "seed_mes_work_order", "seed_mes_work_order_software", "seed_mes_quality_inspection", "seed_mes_inspection_defect");
    static final List<String> OTHER_SCHEMAS = List.of("data_readiness", "integration", "configuration", "release", "audit");
    static BootstrappedPostgres pg;
    static HikariDataSource dataSource;
    @BeforeAll
    static void migrate() {
        pg = BootstrappedPostgres.shared();
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(pg.jdbcUrl());
        dataSource.setUsername(SCHEMA);
        dataSource.setPassword(pg.credentialFor(SCHEMA));
        dataSource.setSchema(SCHEMA);
        Flyway flyway = new LegacyIntegrationPersistence().legacyIntegrationFlyway(dataSource);
        flyway.migrate();
    }
    @AfterAll
    static void close() {
        dataSource.close();
    }
    static Connection connect() throws SQLException {
        return DriverManager.getConnection(pg.jdbcUrl(), SCHEMA, pg.credentialFor(SCHEMA));
    }
    static List<List<Object>> rows(Connection c, String sql, Object... params) throws SQLException {
        try (PreparedStatement s = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                s.setObject(i + 1, params[i]);
            }
            List<List<Object>> out = new ArrayList<>();
            try (ResultSet r = s.executeQuery()) {
                while (r.next()) {
                    List<Object> row = new ArrayList<>();
                    for (int i = 1; i <= r.getMetaData().getColumnCount(); i++) {
                        row.add(r.getObject(i));
                    }
                    out.add(row);
                }
            }
            return out;
        }
    }
    /** Runs the statement in a transaction bound to the tenant (SET LOCAL through set_config). */
    static void inTenant(String tenant, String sql, Object... params) throws SQLException {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            rows(c, "SELECT set_config('app.tenant_id', ?, true)", tenant);
            try (PreparedStatement s = c.prepareStatement(sql)) {
                for (int i = 0; i < params.length; i++) {
                    s.setObject(i + 1, params[i]);
                }
                s.executeUpdate();
            }
            c.commit();
        }
    }
    static long count(String tenant, String table) throws SQLException {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            if (tenant != null) {
                rows(c, "SELECT set_config('app.tenant_id', ?, true)", tenant);
            }
            long n = ((Number) rows(c, "SELECT count(*) FROM " + SCHEMA + "." + table).get(0).get(0)).longValue();
            c.rollback();
            return n;
        }
    }
    // ------------------------------------------------------------------------------------------------ rows of each table
    record Doc(String tenant, String documentId, String sha) {
        String bucket() {
            return "autoreliance-raw-dev";
        }
        String key() {
            return tenant + "/raw/documents/" + documentId + "/" + sha + ".pdf";
        }
    }
    static Doc newDocument(String tenant) throws SQLException {
        Doc d = new Doc(tenant, UUID.randomUUID().toString(), H1);
        insertDocument(d, d.bucket(), d.key());
        return d;
    }
    static void insertDocument(Doc d, String bucket, String key) throws SQLException {
        inTenant(d.tenant(), "INSERT INTO " + SCHEMA + ".document (tenant_id, document_id, content_sha256, object_bucket, object_key, content_type, "
                + "size_bytes, source_system, source_document_key, discovered_at) VALUES (?::uuid, ?::uuid, ?, ?, ?, 'application/pdf', 2048, "
                + "'FICTIONAL-DMS', ?, now())", d.tenant(), d.documentId(), d.sha(), bucket, key, "DOC-" + d.documentId());
    }
    static final String EXTRACTION = "INSERT INTO " + SCHEMA + ".document_extraction (id, tenant_id, document_id, content_sha256, status, "
            + "failure_reason, extractor_version, page_count, text_sha256, text_size_bytes, text_object_bucket, text_object_key, event_id, "
            + "started_at, finished_at) VALUES (?::uuid, ?::uuid, ?::uuid, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::uuid, now(), ?::timestamptz)";
    static void insertExtraction(Doc d, String status, String reason, String textSha, Long size, String bucket, String key, boolean finished)
            throws SQLException {
        inTenant(d.tenant(), EXTRACTION, UUID.randomUUID().toString(), d.tenant(), d.documentId(), d.sha(), status, reason,
                "fictional-extractor-1", 3, textSha, size, bucket, key, UUID.randomUUID().toString(), finished ? "2099-01-01T00:00:00Z" : null);
    }
    static String textKey(Doc d, String textSha) {
        return d.tenant() + "/text/documents/" + d.documentId() + "/" + textSha + ".txt";
    }
    /** One valid row per table for a tenant. */
    static final Map<String, Function<String, ThrowingInsert>> INSERTS = new LinkedHashMap<>();
    interface ThrowingInsert {
        void run() throws SQLException;
    }
    static {
        INSERTS.put("outbox", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".outbox (id, tenant_id, aggregate_id, event_type, payload, topic, "
                + "partition_key) VALUES (?::uuid, ?::uuid, 'fictional', 'document.text.extracted', '{}'::jsonb, 'document.text.extracted', ?)",
                UUID.randomUUID().toString(), t, t + ":fictional"));
        INSERTS.put("connector_checkpoint", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".connector_checkpoint (connector_name, tenant_id, "
                + "checkpoint_value) VALUES (?, ?::uuid, '2026-11-02T09:00:00Z')", "fictional-" + UUID.randomUUID().toString().substring(0, 8), t));
        INSERTS.put("connector_run", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".connector_run (id, tenant_id, connector_name, record_counts) "
                + "VALUES (?::uuid, ?::uuid, 'fictional-erp', '{\"read\": 3}'::jsonb)", UUID.randomUUID().toString(), t));
        INSERTS.put("document", t -> () -> newDocument(t));
        INSERTS.put("document_extraction", t -> () -> insertExtraction(newDocument(t), "queued", null, null, null, null, null, false));
        INSERTS.put("source_record_published", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".source_record_published (tenant_id, topic, "
                + "natural_key, content_hash) VALUES (?::uuid, 'erp.purchaseorder.updated', ?, ?)", t, "FICTIONAL-SRC|PO-" + UUID.randomUUID(), H1));
    }
    static {
        INSERTS.put("inbox_event", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".inbox_event (event_id, tenant_id, consumer_group) "
                + "VALUES (?::uuid, ?::uuid, 'legacy-integration-identity')", UUID.randomUUID().toString(), t));
        INSERTS.put("test_result_published", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".test_result_published (tenant_id, test_result_id, "
                + "occurrence_version, content_hash) VALUES (?::uuid, ?::uuid, 1, ?)", t, UUID.randomUUID().toString(), H1));
        INSERTS.put("test_result_pending", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".test_result_pending (tenant_id, test_result_id, "
                + "connector_name, payload, ecu, firmware_version, calibration_id) VALUES (?::uuid, ?::uuid, 'jenkins', '{}'::jsonb, 'E', 'F', 'C')", t,
                UUID.randomUUID().toString()));
        INSERTS.put("storage_provisioning", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".storage_provisioning (tenant_id, approval_ref, "
                + "reason, raw_bucket, text_bucket, operator, audit_event_id) VALUES (?::uuid, 'DEC-2026-12-13-fictional', 'physical-isolation', "
                + "'autoreliance-raw-ci-x', 'autoreliance-text-ci-x', 'fictional-operator', ?::uuid)", t, UUID.randomUUID().toString()));
        INSERTS.put("identity_software_artifact", t -> () -> inTenant(t, "INSERT INTO " + SCHEMA + ".identity_software_artifact (tenant_id, "
                + "canonical_id, ecu, firmware_version, calibration_id, entity_version) VALUES (?::uuid, ?::uuid, 'FICT-ECU', '1.0.0', 'FICT-CAL', 1)",
                t, UUID.randomUUID().toString()));
    }
    static List<String> tables() {
        return List.copyOf(INSERTS.keySet());
    }
    // ------------------------------------------------------------------------------------------------ migrations and catalog
    @Test
    void flywayAppliesTheMigrationsAndTheSchemaHasExactlyTheDesignedTables() throws SQLException {
        try (Connection c = connect()) {
            List<List<Object>> history = rows(c, "SELECT version, success FROM " + SCHEMA + ".flyway_schema_history WHERE version IS NOT NULL ORDER BY installed_rank");
            assertThat(history).containsExactly(List.of("1", true), List.of("2", true), List.of("3", true), List.of("4", true), List.of("5", true), List.of("6", true),
                List.of("7", true), List.of("8", true), List.of("9", true), List.of("10", true));
            Set<String> tables = new TreeSet<>();
            for (List<Object> r : rows(c, "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    + "WHERE n.nspname = ? AND c.relkind = 'r' AND c.relname <> 'flyway_schema_history'", SCHEMA)) {
                tables.add((String) r.get(0));
            }
            Set<String> all = new TreeSet<>(TABLES);
            all.addAll(SEED_TABLES);
            assertThat(tables).isEqualTo(all);
            assertThat(tables).doesNotContain("document_text");
        }
        assertThat(INSERTS.keySet()).containsExactlyInAnyOrderElementsOf(TABLES);
    }
    @Test
    void everyTableHasForcedRowLevelSecurityATenantPolicyAndIsOwnedByTheContextRole() throws SQLException {
        try (Connection c = connect()) {
            Set<String> all = new TreeSet<>(TABLES);
            all.addAll(SEED_TABLES);
            for (String table : all) {
                List<Object> row = rows(c, "SELECT c.relrowsecurity, c.relforcerowsecurity, pg_get_userbyid(c.relowner), "
                        + "(SELECT count(*) FROM pg_policies p WHERE p.schemaname = n.nspname AND p.tablename = c.relname AND p.policyname = 'tenant_isolation'), "
                        + "(SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = 'tenant_id') "
                        + "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = ? AND c.relname = ?", SCHEMA, table).get(0);
                assertThat(row).as(table).containsExactly(true, true, SCHEMA, 1L, "uuid");
            }
        }
    }
    @Test
    void noColumnIsByteaOidOrLoAndNoLargeObjectExists() throws SQLException {
        try (Connection c = connect()) {
            assertThat(rows(c, "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = ? "
                    + "AND (data_type = 'bytea' OR udt_name IN ('bytea', 'oid', 'lo'))", SCHEMA)).isEmpty();
            assertThat(rows(c, "SELECT count(*) FROM pg_largeobject_metadata").get(0).get(0)).isEqualTo(0L);
        }
    }
    @Test
    void theContextRoleCannotUseTheDataReadinessSchemaOrAnyOtherContextSchema() throws SQLException {
        try (Connection c = connect()) {
            for (String other : OTHER_SCHEMAS) {
                assertThat(rows(c, "SELECT has_schema_privilege(?, ?, 'USAGE'), has_schema_privilege(?, ?, 'CREATE')", SCHEMA, other, SCHEMA, other).get(0))
                        .as(other).containsExactly(false, false);
            }
            assertThatThrownBy(() -> rows(c, "SELECT count(*) FROM data_readiness.document_extraction"))
                    .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("42501"));
        }
    }
    // ------------------------------------------------------------------------------------------------ tenant isolation
    @ParameterizedTest
    @MethodSource("tables")
    void tenantACannotReadTenantBsRowsAndNoTenantSeesNothing(String table) throws SQLException {
        long a = count(TENANT_A, table);
        long b = count(TENANT_B, table);
        INSERTS.get(table).apply(TENANT_B).run();
        assertThat(count(TENANT_B, table)).isEqualTo(b + 1);
        assertThat(count(TENANT_A, table)).as("tenant A sees none of tenant B's rows").isEqualTo(a);
        assertThat(count(null, table)).as("no tenant in context, no row").isZero();
    }
    @Test
    void aRowCannotBeWrittenForAnotherTenantThanTheBoundOne() {
        assertThatThrownBy(() -> {
            try (Connection c = connect()) {
                c.setAutoCommit(false);
                rows(c, "SELECT set_config('app.tenant_id', ?, true)", TENANT_A);
                try (PreparedStatement s = c.prepareStatement("INSERT INTO " + SCHEMA + ".connector_checkpoint (connector_name, tenant_id, "
                        + "checkpoint_value) VALUES ('fictional-x', ?::uuid, 'x')")) {
                    s.setString(1, TENANT_B);
                    s.executeUpdate();
                }
            }
        }).isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("42501"));
    }
    @Test
    void eachTenantSeesOnlyItsOwnFictionalSeedRows() throws SQLException {
        for (String table : SEED_TABLES) {
            for (String tenant : List.of(TENANT_A, TENANT_B)) {
                try (Connection c = connect()) {
                    c.setAutoCommit(false);
                    rows(c, "SELECT set_config('app.tenant_id', ?, true)", tenant);
                    List<Object> r = rows(c, "SELECT count(*), count(*) FILTER (WHERE tenant_id <> ?::uuid) FROM " + SCHEMA + "." + table, tenant).get(0);
                    assertThat(((Number) r.get(0)).longValue()).as(table + " " + tenant).isPositive();
                    assertThat(((Number) r.get(1)).longValue()).as(table + " " + tenant).isZero();
                    c.rollback();
                }
            }
            assertThat(count(null, table)).as(table).isZero();
        }
    }
    // ------------------------------------------------------------------------------------------------ the constraints
    @Test
    void theRawObjectKeyAndBucketMustBeTheTenantsLayout() throws SQLException {
        Doc d = new Doc(TENANT_A, UUID.randomUUID().toString(), H1);
        List<String[]> bad = List.of(
                new String[] {d.bucket(), TENANT_B + "/raw/documents/" + d.documentId() + "/" + H1 + ".pdf"},
                new String[] {d.bucket(), TENANT_A + "/text/documents/" + d.documentId() + "/" + H1 + ".pdf"},
                new String[] {d.bucket(), TENANT_A + "/raw/documents/" + d.documentId() + "/" + H2 + ".pdf"},
                new String[] {d.bucket(), "/" + d.key()},
                new String[] {"autoreliance-text-dev", d.key()},
                new String[] {"autoreliance-raw-dev-" + TENANT_B, d.key()},
                new String[] {"autoreliance-raw-Dev", d.key()},
                new String[] {"other-bucket", d.key()});
        for (String[] b : bad) {
            assertThatThrownBy(() -> insertDocument(d, b[0], b[1])).as(b[0] + " " + b[1]).isInstanceOfSatisfying(SQLException.class,
                    e -> assertThat(e.getSQLState()).isEqualTo("23514"));
        }
        insertDocument(d, "autoreliance-raw-dev-" + TENANT_A, d.key());
        Doc revised = new Doc(TENANT_A, d.documentId(), H2);
        insertDocument(revised, revised.bucket(), revised.key());  // a revised PDF of the same document is a new content-version row
    }
    @Test
    void aBadHashSizeOrContentTypeIsRejected() {
        String id = UUID.randomUUID().toString();
        for (String sql : List.of(
                "('" + TENANT_A + "', '" + id + "', 'ABC', 'autoreliance-raw-dev', 'k', 'application/pdf', 1, 'S', 'K', now())",
                "('" + TENANT_A + "', '" + id + "', '" + H1 + "', 'autoreliance-raw-dev', '" + TENANT_A + "/raw/documents/" + id + "/" + H1 + ".pdf', 'application/pdf', 0, 'S', 'K', now())",
                "('" + TENANT_A + "', '" + id + "', '" + H1 + "', 'autoreliance-raw-dev', '" + TENANT_A + "/raw/documents/" + id + "/" + H1 + ".pdf', 'text/plain', 1, 'S', 'K', now())")) {
            assertThatThrownBy(() -> inTenant(TENANT_A, "INSERT INTO " + SCHEMA + ".document (tenant_id, document_id, content_sha256, object_bucket, "
                    + "object_key, content_type, size_bytes, source_system, source_document_key, discovered_at) VALUES " + sql))
                    .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));
        }
    }
    @Test
    void theExtractionStatesHoldTheirFieldsAndTheTextObjectIsTheTenantsLayout() throws SQLException {
        Doc d = newDocument(TENANT_A);
        String tk = textKey(d, H2);
        record Bad(String status, String reason, String sha, Long size, String bucket, String key, boolean finished) {
        }
        List<Bad> bad = List.of(
                new Bad("failed", null, null, null, null, null, true),
                new Bad("queued", "extractor-timeout", null, null, null, null, false),
                new Bad("extracted", null, null, null, null, null, true),
                new Bad("extracted", null, H2, 10L, "autoreliance-text-dev", null, true),
                new Bad("extracted", null, H2, 10L, null, tk, true),
                new Bad("extracted", null, H2, 10L, "autoreliance-text-dev", textKey(d, H1), true),
                new Bad("extracted", null, H2, 10L, "autoreliance-raw-dev", tk, true),
                new Bad("extracted", null, H2, 10L, "autoreliance-text-dev-" + TENANT_B, tk, true),
                new Bad("extracted", null, "XYZ", 10L, null, null, true),
                new Bad("unknown", null, null, null, null, null, false),
                new Bad("failed", "Not A Code", null, null, null, null, true));
        for (Bad b : bad) {
            assertThatThrownBy(() -> insertExtraction(d, b.status(), b.reason(), b.sha(), b.size(), b.bucket(), b.key(), b.finished())).as(b.toString())
                    .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));
        }
        insertExtraction(d, "extracted", null, H2, 10L, "autoreliance-text-dev", tk, true);
        Doc inline = newDocument(TENANT_A);
        insertExtraction(inline, "extracted", null, H2, 10L, null, null, true);
        assertThatThrownBy(() -> insertExtraction(inline, "extracted", null, H2, 10L, null, null, true)).as("one extraction per content version")
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23505"));
        Doc failed = newDocument(TENANT_A);
        insertExtraction(failed, "failed", "extractor-timeout", null, null, null, null, true);
    }
    @Test
    void anExtractionNeedsItsDocumentContentVersion() {
        Doc missing = new Doc(TENANT_A, UUID.randomUUID().toString(), H1);
        assertThatThrownBy(() -> insertExtraction(missing, "queued", null, null, null, null, null, false))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23503"));
    }
    @Test
    void aConnectorRunIsFinishedExactlyWhenItHasAnOutcomeAndCountsAreAnObject() {
        for (String values : List.of("'running', now()", "'succeeded', NULL", "'unknown', NULL")) {
            assertThatThrownBy(() -> inTenant(TENANT_A, "INSERT INTO " + SCHEMA + ".connector_run (id, tenant_id, connector_name, outcome, finished_at) "
                    + "VALUES (?::uuid, ?::uuid, 'fictional-erp', " + values + ")", UUID.randomUUID().toString(), TENANT_A)).as(values)
                    .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));
        }
        assertThatThrownBy(() -> inTenant(TENANT_A, "INSERT INTO " + SCHEMA + ".connector_run (id, tenant_id, connector_name, record_counts) "
                + "VALUES (?::uuid, ?::uuid, 'fictional-erp', '[1]'::jsonb)", UUID.randomUUID().toString(), TENANT_A))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));
    }
    @Test
    void thePublishedStateIsForTheFourErpAndMesTopicsOnly() {
        assertThatThrownBy(() -> inTenant(TENANT_A, "INSERT INTO " + SCHEMA + ".source_record_published (tenant_id, topic, natural_key, content_hash) "
                + "VALUES (?::uuid, 'document.text.extracted', 'FICTIONAL|X', ?)", TENANT_A, H1))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));
    }
}
