package com.autoreliance.legacyintegration.provision;
import com.autoreliance.legacyintegration.storage.LayoutCacheRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.ConnectorRuntimeConfig;
import com.autoreliance.legacyintegration.connector.TenantTransactions;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.ObjectKeys;
import com.autoreliance.legacyintegration.storage.ObjectLocation;
import com.autoreliance.legacyintegration.storage.S3StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageException;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storageconfig.JdbcStoredMetadata;
import com.autoreliance.legacyintegration.storageconfig.OutboxLayoutAudit;
import com.autoreliance.legacyintegration.storageconfig.VaultStorageSecrets;
import com.autoreliance.outbox.OutboxRelay;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.PreparedStatement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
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
import org.springframework.mock.env.MockEnvironment;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.core.VaultTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.12c end-to-end test of the dedicated-bucket exception path, with Testcontainers: Garage (admin API), PostgreSQL (bootstrapped),
 * Vault in dev mode, and Kafka, each from the image pinned in platform/docker-compose.yml. The {@code storage-provision} command runs
 * in-process ({@link StorageProvisionCommand#run}) with a Vault token whose policy is the compose policy {@code storage-provision}, read
 * from platform/vault/init.sh. Checked:
 * <ul>
 * <li>tenants without a dedicated entry never get buckets: the store holds exactly the two shared buckets and the exception tenant's pair;</li>
 * <li>the exception tenant gets its own two buckets, and its two Vault credentials are the dedicated keys (legacy-integration reads and
 * writes both, data-readiness reads the text bucket only);</li>
 * <li>a second run exits 0, changes nothing, and emits no event; the real outbox relay delivers exactly one
 * {@code storage.dedicated-provisioned} event with the approval reference to Kafka;</li>
 * <li>a tenant with committed rows naming a shared bucket is refused (exit 2, {@code LAYOUT_CHANGE_REQUIRES_MIGRATION}, the ADR-022
 * resolution), gets one {@code storage.layout-refused} event, and no bucket;</li>
 * <li>rollout: an adapter initialized before provisioning refuses the tenant it does not know, with zero store requests; an adapter
 * initialized after it serves the dedicated buckets with the credentials from Vault;</li>
 * <li>bypass: a dedicated entry written to Vault by hand for a tenant with an object under its shared prefix is refused at adapter
 * initialization and never served from the shared layout.</li>
 * </ul>
 * No secret reaches the command output or a Kafka record. All tenants, decisions, and values are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class StorageProvisionEndToEndTest {
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    static final String SCHEMA = LegacyIntegrationPersistence.SCHEMA;
    static final String ENV = "ci";
    static final String ROOT = UUID.randomUUID().toString();
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String APPROVAL = "DEC-2026-12-14-fictional-e2e";
    static final UUID A = UUID.randomUUID();
    static final UUID B = UUID.randomUUID();
    /** The approved exception tenant, onboarded with a dedicated entry and no credential. */
    static final UUID C = UUID.randomUUID();
    /** A tenant with committed rows naming the shared raw bucket: its layout change is refused. */
    static final UUID D = UUID.randomUUID();
    /** A tenant with an object under its shared prefix whose entry was set to dedicated by hand (storage-provision bypassed). */
    static final UUID E = UUID.randomUUID();
    static GarageTestStore garage;
    static StorageCredentials shared;
    static GenericContainer<?> vault;
    static KafkaContainer kafka;
    static HikariDataSource contextDs;
    static HikariDataSource relayDs;
    static KafkaProducer<String, byte[]> producer;
    static String provisionToken;
    @TempDir
    static Path dir;
    static String provisionPolicy() throws Exception {
        String init = Files.readString(REPO.resolve("platform/vault/init.sh"));
        Matcher m = Pattern.compile("vault policy write storage-provision - >/dev/null <<'EOF'\\R(.*?)\\REOF", Pattern.DOTALL).matcher(init);
        if (!m.find()) {
            throw new IllegalStateException("no storage-provision policy in platform/vault/init.sh");
        }
        return m.group(1);
    }
    static String cli(String... args) throws Exception {
        List<String> cmd = new ArrayList<>(List.of("env", "VAULT_ADDR=http://127.0.0.1:8200", "VAULT_TOKEN=" + ROOT, "vault"));
        cmd.addAll(List.of(args));
        var result = vault.execInContainer(cmd.toArray(String[]::new));
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("vault " + args[0] + " failed: " + result.getStderr().replace(ROOT, "***"));
        }
        return result.getStdout().strip();
    }
    static void dedicatedEntry(UUID tenant) throws Exception {
        cli("kv", "put", "-mount=kv", "tenants/" + tenant + "/storage/layout", "storage.layout=dedicated", "storage.layout.reason=physical-isolation",
                "storage.layout.approval-ref=" + APPROVAL, "storage.layout.approved-at=2026-12-14");
    }
    static void sharedCredential(UUID tenant) throws Exception {
        for (String role : List.of("legacy-integration", "data-readiness")) {
            cli("kv", "put", "-mount=kv", "tenants/" + tenant + "/storage/" + role, "accessKeyId=" + shared.accessKeyId(),
                    "secretAccessKey=" + shared.secretAccessKey());
        }
    }
    @BeforeAll
    static void start() throws Exception {
        garage = GarageTestStore.start();
        shared = garage.createKey("legacy-integration-shared");
        garage.bucketsFor("legacy-integration-shared", "autoreliance-raw-ci", "autoreliance-text-ci");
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
        vault = new GenericContainer<>(DockerImageName.parse(GarageTestStore.composeImage("vault"))).withExposedPorts(8200)
                .withEnv("VAULT_DEV_ROOT_TOKEN_ID", ROOT).withEnv("VAULT_DEV_LISTEN_ADDRESS", "0.0.0.0:8200").withCommand("server", "-dev")
                .waitingFor(Wait.forHttp("/v1/sys/health").forStatusCode(200));
        vault.start();
        cli("secrets", "enable", "-path=kv", "kv-v2");
        vault.copyFileToContainer(Transferable.of(provisionPolicy(), 0644), "/tmp/storage-provision.hcl");
        cli("policy", "write", "storage-provision", "/tmp/storage-provision.hcl");
        provisionToken = cli("token", "create", "-policy=storage-provision", "-field=token");
        cli("kv", "put", "-mount=kv", "platform/storage/settings", "endpoint=" + garage.settings().endpoint(), "region=garage", "pathStyle=true");
        cli("kv", "put", "-mount=kv", "platform/storage/admin", "backend=garage", "adminUrl=" + garage.adminUrl(), "adminToken=" + garage.adminToken());
        for (UUID seed : List.of(A, B)) {
            cli("kv", "put", "-mount=kv", "tenants/" + seed + "/storage/layout", "storage.layout=shared");
            sharedCredential(seed);
        }
        dedicatedEntry(C);
        sharedCredential(D);
        dedicatedEntry(D);
        insertDocument(D, "autoreliance-raw-ci");
        sharedCredential(E);
        putSharedObject(E);
        dedicatedEntry(E);
        kafka = new KafkaContainer(DockerImageName.parse(GarageTestStore.composeImage("kafka")).asCompatibleSubstituteFor("apache/kafka"));
        kafka.start();
        producer = new KafkaProducer<>(OutboxRelay.producerProperties(kafka.getBootstrapServers(), "legacy-integration-test"));
    }
    @AfterAll
    static void stop() {
        if (producer != null) {
            producer.close();
        }
        for (AutoCloseable c : new AutoCloseable[] {relayDs, contextDs, garage}) {
            try {
                if (c != null) {
                    c.close();
                }
            } catch (Exception ignored) {
                // closing a test resource
            }
        }
        if (kafka != null) {
            kafka.stop();
        }
        if (vault != null) {
            vault.stop();
        }
    }
    static VaultTemplate rootVault() {
        return new VaultTemplate(VaultEndpoint.from(URI.create("http://" + vault.getHost() + ":" + vault.getMappedPort(8200))),
                new TokenAuthentication(ROOT));
    }
    static void insertDocument(UUID tenant, String bucket) throws Exception {
        UUID doc = UUID.randomUUID();
        String sha = sha("FICTIONAL " + doc);
        new TenantTransactions(contextDs).inTenant(tenant.toString(), c -> {
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO legacy_integration.document (tenant_id, document_id, content_sha256, "
                    + "object_bucket, object_key, content_type, size_bytes, source_system, source_document_key, discovered_at) "
                    + "VALUES (?, ?, ?, ?, ?, 'application/pdf', 10, 'fictional-dms', ?, now())")) {
                ps.setObject(1, tenant);
                ps.setObject(2, doc);
                ps.setString(3, sha);
                ps.setString(4, bucket);
                ps.setString(5, ObjectKeys.raw(tenant, doc, sha));
                ps.setString(6, "FICTIONAL-" + doc);
                return ps.executeUpdate();
            }
        });
    }
    static void putSharedObject(UUID tenant) throws Exception {
        LayoutResolver layouts = new LayoutResolver(ENV, List.of(tenant), t -> null, Clock.systemUTC());
        try (S3StorageProvider writer = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, garage.settings(), layouts, t -> shared)) {
            String content = "FICTIONAL shared object of " + tenant;
            String sha = sha(content);
            ObjectLocation l = writer.locate(tenant, BucketRole.RAW, ObjectKeys.raw(tenant, UUID.randomUUID(), sha));
            writer.put(tenant, BucketRole.RAW, l, Files.writeString(Files.createTempFile("shared-", ".pdf"), content), sha);
        }
    }
    record Run(int exit, String out, String err) {
    }
    static Run provision(UUID tenant) throws Exception {
        Path token = Files.writeString(dir.resolve("storage-provision-" + UUID.randomUUID()), provisionToken);
        MockEnvironment env = new MockEnvironment().withProperty("AUTORELIANCE_ENV", ENV)
                .withProperty("VAULT_ADDR", "http://" + vault.getHost() + ":" + vault.getMappedPort(8200))
                .withProperty("AUTORELIANCE_VAULT_AUTH_FILE", token.toString())
                .withProperty("autoreliance.db." + SCHEMA + ".url", BootstrappedPostgres.shared().jdbcUrl())
                .withProperty("autoreliance.db." + SCHEMA + ".password", BootstrappedPostgres.shared().credentialFor(SCHEMA));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exit = StorageProvisionCommand.run(new String[] {"--tenant", tenant.toString(), "--operator", "fictional-operator@example.invalid"}, env,
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8));
        Run run = new Run(exit, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
        for (String secret : List.of(shared.secretAccessKey(), garage.adminToken(), provisionToken, ROOT)) {
            assertThat(run.out() + run.err()).doesNotContain(secret);
        }
        return run;
    }
    static Set<String> buckets() throws Exception {
        HttpResponse<String> r = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(garage.adminUrl() + "/v2/ListBuckets"))
                .header("Authorization", "Bearer " + garage.adminToken()).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(r.statusCode()).isEqualTo(200);
        Set<String> names = new TreeSet<>();
        for (JsonNode b : JSON.readTree(r.body())) {
            for (JsonNode alias : b.path("globalAliases")) {
                names.add(alias.asString());
            }
        }
        return names;
    }
    static StorageCredentials vaultCredential(UUID tenant, String role) {
        var secret = rootVault().opsForVersionedKeyValue("kv").get("tenants/" + tenant + "/storage/" + role);
        Map<String, Object> data = secret.getData();
        return new StorageCredentials((String) data.get("accessKeyId"), (String) data.get("secretAccessKey"));
    }
    /** Publishes the outbox to Kafka and returns the audit events of the tenants, read from the topic. */
    static List<JsonNode> auditEventsOnKafka(Set<String> tenants, String action) throws Exception {
        OutboxRelay relay = new OutboxRelay(relayDs, SCHEMA, producer, 100, Duration.ofSeconds(30));
        for (OutboxRelay.Result relayed = relay.publishPending(); relayed.published() > 0; relayed = relay.publishPending()) {
            assertThat(relayed.failed()).isZero();
        }
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        List<JsonNode> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("audit.event.recorded"));
            long deadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    assertThat(r.value()).doesNotContain(shared.secretAccessKey()).doesNotContain(garage.adminToken());
                    JsonNode e = JSON.readTree(r.value());
                    if (tenants.contains(e.get("tenantId").asString()) && action.equals(e.get("payload").get("action").asString())) {
                        found.add(e);
                    }
                }
            }
        }
        return found;
    }
    @Test
    void theExceptionPathEndToEnd() throws Exception {
        StorageInitializer.LayoutAudit audit = new OutboxLayoutAudit(contextDs, Clock.systemUTC());
        VaultStorageSecrets secrets = new VaultStorageSecrets(rootVault());
        // Rollout, before: an adapter that initialized before the exception tenant was onboarded refuses it, with no store request.
        S3StorageProvider before = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(A, B), secrets, new JdbcStoredMetadata(contextDs), audit,
                Clock.systemUTC()).provider();
        assertThatThrownBy(() -> before.locate(C, BucketRole.RAW, ObjectKeys.raw(C, UUID.randomUUID(), "ab".repeat(32))))
                .isInstanceOf(StorageException.Refused.class).hasMessageContaining("LAYOUT_UNKNOWN_TENANT");
        assertThat(buckets()).containsExactly("autoreliance-raw-ci", "autoreliance-text-ci");
        // The exception tenant is provisioned once.
        Run first = provision(C);
        assertThat(first.exit()).as(first.err()).isZero();
        assertThat(first.out()).startsWith("storage-provision: provisioned:").contains(APPROVAL, "roll out data-platform");
        Run again = provision(C);
        assertThat(again.exit()).as(again.err()).isZero();
        assertThat(again.out()).startsWith("storage-provision: unchanged:").contains("nothing changed");
        // The tenant with committed rows is refused, fail closed, and gets no bucket.
        Run refused = provision(D);
        assertThat(refused.exit()).isEqualTo(StorageProvisionCommand.REFUSED);
        assertThat(refused.err()).contains("LAYOUT_CHANGE_REQUIRES_MIGRATION", "ADR-022", D.toString());
        // Seed tenants never get buckets; only the exception tenant's pair was created.
        assertThat(buckets()).containsExactly("autoreliance-raw-ci", "autoreliance-raw-ci-" + C, "autoreliance-text-ci", "autoreliance-text-ci-" + C);
        // The credentials in Vault are the dedicated keys.
        StorageCredentials li = vaultCredential(C, "legacy-integration");
        StorageCredentials dr = vaultCredential(C, "data-readiness");
        assertThat(li.accessKeyId()).isNotEqualTo(shared.accessKeyId()).isNotEqualTo(dr.accessKeyId());
        // Exactly one provisioning event reached Kafka, and one refusal for D.
        List<JsonNode> provisioned = auditEventsOnKafka(Set.of(C.toString(), D.toString()), "storage.dedicated-provisioned");
        assertThat(provisioned).hasSize(1);
        assertThat(provisioned.get(0).get("tenantId").asString()).isEqualTo(C.toString());
        assertThat(provisioned.get(0).get("payload").get("details").get("approvalRef").asString()).isEqualTo(APPROVAL);
        List<JsonNode> refusals = auditEventsOnKafka(Set.of(D.toString()), "storage.layout-refused");
        assertThat(refusals).hasSize(1);
        assertThat(refusals.get(0).get("payload").get("actor").get("id").asString()).isEqualTo(JdbcProvisionRecords.ACTOR);
        // Rollout, after: a re-initialized adapter serves the dedicated buckets with the credentials from Vault; the running one still
        // refuses the tenant.
        Thread.sleep(2000); // grant propagation
        try (S3StorageProvider after = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(A, B, C), secrets, new JdbcStoredMetadata(contextDs), audit,
                Clock.systemUTC()).provider()) {
            for (BucketRole role : BucketRole.values()) {
                String content = "FICTIONAL dedicated " + role + " " + UUID.randomUUID();
                String sha = sha(content);
                UUID doc = UUID.randomUUID();
                ObjectLocation l = after.locate(C, role, role == BucketRole.RAW ? ObjectKeys.raw(C, doc, sha) : ObjectKeys.text(C, doc, sha));
                assertThat(l.bucket()).isEqualTo("autoreliance-" + (role == BucketRole.RAW ? "raw" : "text") + "-ci-" + C);
                Path in = Files.writeString(dir.resolve("in-" + role), content);
                after.put(C, role, l, in, sha);
                after.get(C, role, l, dir.resolve("out-" + role), sha);
                // The data-readiness key of the tenant reads its text bucket and nothing on raw, and writes nothing.
                LayoutResolver dedicated = new LayoutResolver(ENV, List.of(C), t -> new LayoutResolver.Entry(Map.of("storage.layout", "dedicated",
                        "storage.layout.reason", "physical-isolation", "storage.layout.approval-ref", APPROVAL, "storage.layout.approved-at",
                        "2026-12-14"), 1), Clock.systemUTC());
                try (S3StorageProvider reader = new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, garage.settings(), dedicated, t -> dr)) {
                    if (role == BucketRole.TEXT) {
                        reader.get(C, role, l, dir.resolve("read-" + role), sha);
                    } else {
                        assertThatThrownBy(() -> reader.get(C, role, l, dir.resolve("read-" + role), sha)).isInstanceOf(StorageException.AccessDenied.class);
                    }
                    assertThatThrownBy(() -> reader.put(C, role, l, in, sha)).isInstanceOf(StorageException.AccessDenied.class);
                }
            }
            assertThat(after.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), "ab".repeat(32))).bucket()).isEqualTo("autoreliance-raw-ci");
        }
        assertThatThrownBy(() -> before.locate(C, BucketRole.TEXT, ObjectKeys.text(C, UUID.randomUUID(), "ab".repeat(32))))
                .isInstanceOf(StorageException.Refused.class);
        before.close();
        // The dedicated tenant keeps no access to the shared buckets: its new credential is denied there.
        assertThat(StorageInitializer.hasSharedObject(ENV, garage.settings(), C, li)).isFalse();
    }
    @Test
    void aDedicatedEntryWrittenByHandForATenantWithSharedObjectsIsRefusedAtInitialization() throws Exception {
        StorageInitializer.Initialized init = StorageInitializer.initialize(LayoutCacheRegistry.LEGACY_INTEGRATION, ENV, List.of(A, E), new VaultStorageSecrets(rootVault()),
                new JdbcStoredMetadata(contextDs), new OutboxLayoutAudit(contextDs, Clock.systemUTC()), Clock.systemUTC());
        try (S3StorageProvider provider = init.provider()) {
            assertThatThrownBy(() -> provider.locate(E, BucketRole.RAW, ObjectKeys.raw(E, UUID.randomUUID(), "ab".repeat(32))))
                    .isInstanceOf(StorageException.Refused.class).hasMessageContaining("LAYOUT_CHANGE_REQUIRES_MIGRATION");
            assertThat(provider.locate(A, BucketRole.RAW, ObjectKeys.raw(A, UUID.randomUUID(), "ab".repeat(32))).bucket()).isEqualTo("autoreliance-raw-ci");
        }
        assertThat(auditEventsOnKafka(Set.of(E.toString()), "storage.layout-refused")).hasSize(1);
        assertThat(buckets()).doesNotContain("autoreliance-raw-ci-" + E, "autoreliance-text-ci-" + E);
    }
    static String sha(String s) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
    }
}
