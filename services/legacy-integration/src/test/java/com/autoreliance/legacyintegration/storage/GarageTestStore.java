package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;
/**
 * A throwaway Garage for tests (tasks 7.7a and 7.7b): the digest-pinned image of platform/docker-compose.yml in a Testcontainers
 * GenericContainer, a single-node layout, and keys and buckets created on request. The RPC secret and every key are generated at run time.
 * Task 7.12b: the admin API v2 on port 3903 with a generated admin token, for the storage-provision tests.
 */
public final class GarageTestStore implements AutoCloseable {
    static final Path SERVICE = Path.of("").toAbsolutePath();
    static final Path REPO = SERVICE.getParent().getParent();
    private final GenericContainer<?> garage;
    private final String adminToken;
    public static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+(?:profiles:|#).*\\R)*\\s+image:\\s*(\\S+)").matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image in docker-compose.yml");
        }
        return m.group(1);
    }
    public static GarageTestStore start() throws Exception {
        return new GarageTestStore();
    }
    private GarageTestStore() throws Exception {
        byte[] rpc = new byte[32];
        new SecureRandom().nextBytes(rpc);
        byte[] admin = new byte[24];
        new SecureRandom().nextBytes(admin);
        adminToken = HexFormat.of().formatHex(admin);
        String config = """
                metadata_dir = "/tmp/meta"
                data_dir = "/tmp/data"
                db_engine = "sqlite"
                replication_factor = 1
                rpc_bind_addr = "[::]:3901"
                rpc_public_addr = "127.0.0.1:3901"
                rpc_secret = "%s"

                [s3_api]
                s3_region = "garage"
                api_bind_addr = "[::]:3900"
                root_domain = ".s3.garage.localhost"

                [admin]
                api_bind_addr = "[::]:3903"
                admin_token = "%s"
                """.formatted(HexFormat.of().formatHex(rpc), adminToken);
        String image = composeImage("garage");
        assertThat(image).contains("@sha256:");
        garage = new GenericContainer<>(DockerImageName.parse(image)).withCopyToContainer(Transferable.of(config), "/etc/garage.toml")
                .withExposedPorts(3900, 3903).waitingFor(Wait.forListeningPorts(3900));
        garage.start();
        exec("/garage", "layout", "assign", "-z", "dc1", "-c", "1G", awaitNodeId());
        exec("/garage", "layout", "apply", "--version", "1");
    }
    /** The settings of this store in the production shape: endpoint, region {@code garage}, path-style. */
    public StorageSettings settings() {
        return new StorageSettings(URI.create("http://" + garage.getHost() + ":" + garage.getMappedPort(3900)), "garage", true);
    }
    /** The admin API v2 base URL and its bearer token (task 7.12b). */
    public URI adminUrl() {
        return URI.create("http://" + garage.getHost() + ":" + garage.getMappedPort(3903));
    }
    public String adminToken() {
        return adminToken;
    }
    public StorageCredentials createKey(String name) throws Exception {
        String key = exec("/garage", "key", "create", name).getStdout();
        return new StorageCredentials(group(key, "Key ID:\\s*(\\S+)"), group(key, "Secret key:\\s*(\\S+)"));
    }
    /** Creates the buckets (when missing) and grants {@code keyName} read, write, and owner on each. */
    public void bucketsFor(String keyName, String... buckets) throws Exception {
        for (String bucket : buckets) {
            garage.execInContainer("/garage", "bucket", "create", bucket);
            exec("/garage", "bucket", "allow", "--read", "--write", "--owner", bucket, "--key", keyName);
        }
        Thread.sleep(2000); // layout and permission propagation
    }
    @Override
    public void close() {
        garage.stop();
    }
    private String awaitNodeId() throws Exception {
        Pattern nodeId = Pattern.compile("([0-9a-f]{16})\\s");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        ExecResult last;
        do {
            last = garage.execInContainer("/garage", "status");
            if (last.getExitCode() == 0) {
                Matcher m = nodeId.matcher(last.getStdout());
                if (m.find()) {
                    return m.group(1);
                }
            }
            Thread.sleep(500);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Garage node did not report its ID within 60 s: " + last.getStdout() + " " + last.getStderr());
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
}
