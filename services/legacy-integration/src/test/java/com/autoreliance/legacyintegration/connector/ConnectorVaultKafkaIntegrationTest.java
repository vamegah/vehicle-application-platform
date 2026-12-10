package com.autoreliance.legacyintegration.connector;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.material;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.purchaseOrder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.autoreliance.events.EventValidator;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.acl.AntiCorruptionLayer;
import com.autoreliance.outbox.OutboxRelay;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.core.VaultTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.2b integration test with Testcontainers: PostgreSQL (bootstrapped), Kafka, and Vault in dev mode, each from the image pinned in
 * platform/docker-compose.yml. The connector credential is written to Vault at kv/tenants/{tenantId}/connectors/{connectorName}, read by
 * the real VaultCredentialSource with a token whose policy is the compose policy of legacy-integration, and handed to the connector for its
 * run; the real outbox relay publishes the run's events to Kafka. Checked: each source event and the run-completion audit event arrives
 * once and is contract-valid; the credential the connector got is the one in Vault; the secret is in no log line, Kafka record, or database
 * row; the token cannot read another path; a missing secret fails the run closed and is audited; and the runtime beans exist only when
 * configured. All data is fictional. Needs Docker.
 */
class ConnectorVaultKafkaIntegrationTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final String TENANT = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910";
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    static final String ROOT = UUID.randomUUID().toString();
    /** The value the fake connector of ConnectorRunnerTest accepts in testConnection; written to Vault, so the run gets it only from there. */
    static final String SECRET = ConnectorRunnerTest.SECRET;
    static GenericContainer<?> vault;
    static KafkaContainer kafka;
    static HikariDataSource contextDs;
    static HikariDataSource relayDs;
    static KafkaProducer<String, byte[]> producer;
    static String serviceToken;
    static ListAppender<ILoggingEvent> logs;
    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+(?:profiles:|#).*\\R)*\\s+image:\\s*(\\S+)").matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image in docker-compose.yml");
        }
        return m.group(1);
    }
    /** The legacy-integration policy of platform/vault/init.sh, read from the file, so the test uses exactly what compose uses. */
    static String composePolicy() throws Exception {
        String init = Files.readString(REPO.resolve("platform/vault/init.sh"));
        Matcher m = Pattern.compile("vault policy write legacy-integration - >/dev/null <<'EOF'\\R(.*?)\\REOF", Pattern.DOTALL).matcher(init);
        if (!m.find()) {
            throw new IllegalStateException("no legacy-integration policy in platform/vault/init.sh");
        }
        return m.group(1);
    }
    static String vaultCli(String... args) throws Exception {
        List<String> cmd = new ArrayList<>(List.of("env", "VAULT_ADDR=http://127.0.0.1:8200", "VAULT_TOKEN=" + ROOT, "vault"));
        cmd.addAll(List.of(args));
        var result = vault.execInContainer(cmd.toArray(String[]::new));
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("vault " + args[0] + " failed: " + result.getStderr().replace(ROOT, "***"));
        }
        return result.getStdout().strip();
    }
    @BeforeAll
    static void start() throws Exception {
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        contextDs = new HikariDataSource();
        contextDs.setJdbcUrl(pg.jdbcUrl());
        contextDs.setUsername(SCHEMA);
        contextDs.setPassword(pg.credentialFor(SCHEMA));
        contextDs.setSchema(SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(contextDs).migrate();
        relayDs = new HikariDataSource();
        relayDs.setJdbcUrl(pg.jdbcUrl());
        relayDs.setUsername(ConnectorRuntimeConfig.RELAY_ROLE);
        relayDs.setPassword(pg.credentialFor(ConnectorRuntimeConfig.RELAY_ROLE));
        vault = new GenericContainer<>(DockerImageName.parse(composeImage("vault"))).withExposedPorts(8200)
                .withEnv("VAULT_DEV_ROOT_TOKEN_ID", ROOT).withEnv("VAULT_DEV_LISTEN_ADDRESS", "0.0.0.0:8200").withCommand("server", "-dev")
                .waitingFor(Wait.forHttp("/v1/sys/health").forStatusCode(200));
        vault.start();
        vaultCli("secrets", "enable", "-path=kv", "kv-v2");
        // world-readable in the container, which runs as the vault user (a host temp file would keep its 0600 mode on Linux)
        vault.copyFileToContainer(org.testcontainers.images.builder.Transferable.of(composePolicy(), 0644), "/tmp/legacy-integration.hcl");
        vaultCli("policy", "write", "legacy-integration", "/tmp/legacy-integration.hcl");
        serviceToken = vaultCli("token", "create", "-policy=legacy-integration", "-field=token");
        kafka = new KafkaContainer(DockerImageName.parse(composeImage("kafka")).asCompatibleSubstituteFor("apache/kafka"));
        kafka.start();
        producer = new KafkaProducer<>(OutboxRelay.producerProperties(kafka.getBootstrapServers(), "legacy-integration-test"));
        logs = new ListAppender<>();
        logs.start();
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).addAppender(logs);
    }
    @AfterAll
    static void stop() {
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).detachAppender(logs);
        if (producer != null) {
            producer.close();
        }
        for (AutoCloseable c : new AutoCloseable[] {relayDs, contextDs}) {
            try {
                if (c != null) {
                    c.close();
                }
            } catch (Exception ignored) {
                // closing a test pool
            }
        }
        if (kafka != null) {
            kafka.stop();
        }
        if (vault != null) {
            vault.stop();
        }
    }
    static VaultTemplate serviceVault() {
        return new VaultTemplate(VaultEndpoint.from(URI.create("http://" + vault.getHost() + ":" + vault.getMappedPort(8200))), new TokenAuthentication(serviceToken));
    }
    static ConnectorRunner runner() {
        return new ConnectorRunner(contextDs, new AntiCorruptionLayer(), new VaultCredentialSource(serviceVault()),
                new Backoff(Duration.ofMillis(1), Duration.ofMillis(2), 2, d -> { }), Clock.systemUTC());
    }
    static Map<String, List<JsonNode>> consume(List<String> topics, Map<String, Integer> raw) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Map<String, List<JsonNode>> byEventId = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(topics);
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    assertThat(r.value()).doesNotContain(SECRET);
                    raw.merge(r.topic(), 1, Integer::sum);
                    JsonNode e = JSON.readTree(r.value());
                    byEventId.computeIfAbsent(e.get("eventId").asString(), k -> new ArrayList<>()).add(e);
                }
                if (raw.values().stream().mapToInt(Integer::intValue).sum() >= 3 && System.currentTimeMillis() > deadline - 15_000) {
                    break;
                }
            }
        }
        return byEventId;
    }
    @Test
    void aRunReadsItsCredentialFromVaultAndItsEventsReachKafkaOnceAndContractValid() throws Exception {
        String name = "fake-vault-" + UUID.randomUUID().toString().substring(0, 8);
        vaultCli("kv", "put", "-mount=kv", "tenants/" + TENANT + "/connectors/" + name, "username=fictional-user", ConnectorRunnerTest.PASSWORD_FIELD + "=" + SECRET);
        String tag = "IT-" + UUID.randomUUID().toString().substring(0, 6);
        ConnectorRunnerTest.FakeConnector connector = new ConnectorRunnerTest.FakeConnector(name, false,
                Map.of("null", new Connector.Batch(List.of(material(tag + "-PN"), purchaseOrder(tag + "-PO")), "1", true)));
        RunSummary run = runner().trigger(connector, TENANT).orElseThrow();
        assertThat(List.of(run.outcome(), run.published())).as("the fake connector accepts only the secret stored in Vault")
                .containsExactly(RunSummary.Outcome.SUCCEEDED, 2L);
        // The PostgreSQL container is shared by every test class of the JVM, so other tests' pending rows may come first: drain them all.
        OutboxRelay relay = new OutboxRelay(relayDs, SCHEMA, producer, 100, Duration.ofSeconds(30));
        for (OutboxRelay.Result relayed = relay.publishPending(); relayed.published() > 0; relayed = relay.publishPending()) {
            assertThat(relayed.failed()).isZero();
        }
        Map<String, Integer> raw = new HashMap<>();
        Map<String, List<JsonNode>> events = consume(List.of("erp.masterdata.changed", "erp.purchaseorder.updated", "audit.event.recorded"), raw);
        List<JsonNode> mine = events.values().stream().flatMap(List::stream).filter(e -> e.toString().contains(tag)
                || e.toString().contains(run.runId().toString())).toList();
        assertThat(mine).hasSize(3);
        for (JsonNode e : mine) {
            assertThat(events.get(e.get("eventId").asString())).as("exactly once").hasSize(1);
            assertThat(EventValidator.validateInbound(e.toString()).status().name()).isEqualTo("VALID");
        }
        JsonNode audit = mine.stream().filter(e -> e.get("eventType").asString().equals("audit.event.recorded")).findFirst().orElseThrow();
        assertThat(audit.get("payload").get("details").get("published").asString()).isEqualTo("2");
        for (ILoggingEvent line : List.copyOf(logs.list)) {
            assertThat(line.getFormattedMessage()).doesNotContain(SECRET).doesNotContain(serviceToken).doesNotContain(ROOT);
        }
        List<String> rows = new ArrayList<>();
        try (var c = contextDs.getConnection(); var s = c.createStatement()) {
            s.execute("SELECT set_config('app.tenant_id', '" + TENANT + "', false)");
            try (var rs = s.executeQuery("SELECT payload::text FROM " + SCHEMA + ".outbox UNION ALL SELECT record_counts::text FROM " + SCHEMA
                    + ".connector_run UNION ALL SELECT checkpoint_value FROM " + SCHEMA + ".connector_checkpoint")) {
                while (rs.next()) {
                    rows.add(rs.getString(1));
                }
            }
        }
        assertThat(rows).isNotEmpty().allSatisfy(r -> assertThat(r).doesNotContain(SECRET));
    }
    @Test
    void aMissingSecretFailsTheRunClosedAndIsAudited() {
        ConnectorRunnerTest.FakeConnector connector = new ConnectorRunnerTest.FakeConnector("fake-unstored-" + UUID.randomUUID().toString().substring(0, 8),
                false, Map.of());
        RunSummary run = runner().trigger(connector, TENANT).orElseThrow();
        assertThat(List.of(run.outcome(), run.failureReason())).containsExactly(RunSummary.Outcome.FAILED, "credential-unavailable");
        assertThat(connector.extractedFrom).isEmpty();
    }
    @Test
    void theServiceTokenReadsConnectorCredentialsAndNothingElse() throws Exception {
        // values generated at run time: the test stores throwaway fields, never a literal credential
        vaultCli("kv", "put", "-mount=kv", "tenants/" + TENANT + "/storage/data-readiness", "field=" + UUID.randomUUID());
        vaultCli("kv", "put", "-mount=kv", "platform/postgres/release", "field=" + UUID.randomUUID());
        VaultTemplate v = serviceVault();
        for (String path : List.of("kv/data/tenants/" + TENANT + "/storage/data-readiness", "kv/data/platform/postgres/release",
                "kv/data/tenants/" + TENANT + "/identity/hmac")) {
            assertThatThrownBy(() -> v.read(path)).as(path).hasMessageContaining("403");
        }
        assertThatThrownBy(() -> v.write("kv/data/tenants/" + TENANT + "/connectors/x", Map.of("data", Map.of("a", "b")))).hasMessageContaining("403");
        assertThat(VaultCredentialSource.path(TENANT, "sample")).isEqualTo("tenants/" + TENANT + "/connectors/sample");
        assertThatThrownBy(() -> VaultCredentialSource.path(TENANT.toUpperCase(), "sample")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VaultCredentialSource.path(TENANT, "../storage")).isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void theVaultAndRelayBeansExistOnlyWhenTheyAreConfigured(@TempDir Path dir) throws Exception {
        Path token = dir.resolve("legacy-integration");
        Files.writeString(token, serviceToken + "\n", StandardCharsets.US_ASCII);
        ApplicationContextRunner contexts = new ApplicationContextRunner().withUserConfiguration(ConnectorRuntimeConfig.class);
        contexts.run(ctx -> {
            assertThat(ctx).doesNotHaveBean(VaultCredentialSource.class);
            assertThat(ctx).doesNotHaveBean(OutboxRelayJob.class);
        });
        contexts.withPropertyValues("VAULT_ADDR=http://" + vault.getHost() + ":" + vault.getMappedPort(8200), "AUTORELIANCE_VAULT_AUTH_FILE=" + token,
                "KAFKA_BOOTSTRAP_SERVERS=" + kafka.getBootstrapServers(), "AUTORELIANCE_DB_LEGACY_INTEGRATION_RELAY_PASSWORD=" + UUID.randomUUID(),
                "autoreliance.db.legacy_integration.url=" + BootstrappedPostgres.shared().jdbcUrl()).run(ctx -> {
                    assertThat(ctx).hasSingleBean(VaultCredentialSource.class);
                    assertThat(ctx).hasSingleBean(OutboxRelayJob.class);
                });
    }
}
