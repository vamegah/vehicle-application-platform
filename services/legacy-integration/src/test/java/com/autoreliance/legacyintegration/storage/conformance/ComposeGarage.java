package com.autoreliance.legacyintegration.storage.conformance;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import java.net.URI;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.HexFormat;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
/**
 * Garage as compose runs it, for the StorageProvider conformance suite (task 7.9): the digest-pinned image and command of the compose
 * {@code garage} service with platform/garage/garage.toml, then platform/garage/bootstrap.sh, unchanged, in the pinned Vault image of the
 * compose {@code garage-bootstrap} service on a shared network. The result is exactly what compose has: the buckets autoreliance-raw-dev and
 * autoreliance-text-dev, the legacy-integration key (read and write on both), and the data-readiness key (read on the text bucket only).
 * Everything else a test needs (a dedicated bucket pair, extra keys, over-broad negative fixtures) is created with the Garage CLI in this
 * throwaway container. Every secret is generated at run time. Task 7.12c: the admin API (3903) is exposed to the test, so storage-provision
 * can provision a dedicated pair here as it does in compose.
 */
public final class ComposeGarage implements AutoCloseable {
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    private static final SecureRandom RANDOM = new SecureRandom();
    private final Network network = Network.newNetwork();
    private final GenericContainer<?> garage;
    public final StorageCredentials legacyIntegration;
    public final StorageCredentials dataReadiness;
    private final String adminToken;
    static String hex(int bytes) {
        byte[] b = new byte[bytes];
        RANDOM.nextBytes(b);
        return HexFormat.of().formatHex(b);
    }
    public static ComposeGarage start() throws Exception {
        return new ComposeGarage();
    }
    private ComposeGarage() throws Exception {
        adminToken = hex(32);
        legacyIntegration = new StorageCredentials("GK" + hex(12), hex(32));
        dataReadiness = new StorageCredentials("GK" + hex(12), hex(32));
        String image = GarageTestStore.composeImage("garage");
        assertThat(image).contains("@sha256:");
        garage = new GenericContainer<>(DockerImageName.parse(image)).withNetwork(network).withNetworkAliases("garage")
                .withCommand("/garage", "server", "--single-node")
                .withEnv("GARAGE_RPC_SECRET", hex(32)).withEnv("GARAGE_ADMIN_TOKEN", adminToken)
                .withCopyFileToContainer(MountableFile.forHostPath(REPO.resolve("platform/garage/garage.toml")), "/etc/garage.toml")
                .withExposedPorts(3900, 3903).waitingFor(Wait.forListeningPorts(3900));
        garage.start();
        String bootstrapImage = GarageTestStore.composeImage("garage-bootstrap");
        assertThat(bootstrapImage).contains("@sha256:");
        try (GenericContainer<?> bootstrap = new GenericContainer<>(DockerImageName.parse(bootstrapImage)).withNetwork(network)
                .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("/bin/sh", "/scripts/bootstrap.sh"))
                .withCopyFileToContainer(MountableFile.forHostPath(REPO.resolve("platform/garage/bootstrap.sh")), "/scripts/bootstrap.sh")
                .withEnv("GARAGE_ADMIN_URL", "http://garage:3903").withEnv("GARAGE_ADMIN_TOKEN", adminToken)
                .withEnv("LEGACY_INTEGRATION_ACCESS_KEY_ID", legacyIntegration.accessKeyId())
                .withEnv("LEGACY_INTEGRATION_SECRET_ACCESS_KEY", legacyIntegration.secretAccessKey())
                .withEnv("DATA_READINESS_ACCESS_KEY_ID", dataReadiness.accessKeyId())
                .withEnv("DATA_READINESS_SECRET_ACCESS_KEY", dataReadiness.secretAccessKey())
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(3)))) {
            bootstrap.start();
            assertThat(bootstrap.getLogs()).contains("garage-bootstrap: done").doesNotContain(legacyIntegration.secretAccessKey())
                    .doesNotContain(dataReadiness.secretAccessKey()).doesNotContain(adminToken);
        }
        Thread.sleep(1000); // grant propagation
    }
    public StorageSettings settings() {
        return new StorageSettings(URI.create("http://" + garage.getHost() + ":" + garage.getMappedPort(3900)), "garage", true);
    }
    /** The admin API v2 base URL and its bearer token (task 7.12c). */
    public URI adminUrl() {
        return URI.create("http://" + garage.getHost() + ":" + garage.getMappedPort(3903));
    }
    public String adminToken() {
        return adminToken;
    }
    /** A new key with no grant. */
    public StorageCredentials createKey(String name) throws Exception {
        String out = exec("/garage", "key", "create", name).getStdout();
        return new StorageCredentials(group(out, "Key ID:\\s*(\\S+)"), group(out, "Secret key:\\s*(\\S+)"));
    }
    public void createBucket(String bucket) throws Exception {
        exec("/garage", "bucket", "create", bucket);
    }
    /** Grants {@code key} on {@code bucket}: read, write, or both. */
    public void allow(String bucket, StorageCredentials key, boolean read, boolean write) throws Exception {
        if (read) {
            exec("/garage", "bucket", "allow", "--read", bucket, "--key", key.accessKeyId());
        }
        if (write) {
            exec("/garage", "bucket", "allow", "--write", bucket, "--key", key.accessKeyId());
        }
        Thread.sleep(1000);
    }
    private ExecResult exec(String... cmd) throws Exception {
        ExecResult r = garage.execInContainer(cmd);
        assertThat(r.getExitCode()).as("%s -> %s", String.join(" ", cmd), r.getStderr()).isZero();
        return r;
    }
    private static String group(String text, String regex) {
        Matcher m = Pattern.compile(regex).matcher(text);
        assertThat(m.find()).as(regex).isTrue();
        return m.group(1);
    }
    @Override
    public void close() {
        garage.stop();
        network.close();
    }
}
