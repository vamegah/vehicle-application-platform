package com.autoreliance.legacyintegration.storage;
import com.autoreliance.legacyintegration.storage.conformance.DigestGate;
import com.autoreliance.legacyintegration.storage.conformance.ExternalBackend;
import com.autoreliance.legacyintegration.storage.conformance.StoreChecks;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.s3.S3Client;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
/**
 * End-to-end check of the external-backend mode (task 7.9d) without a cloud account: SeaweedFS (the digest-pinned CI container) is
 * provisioned the way an operator provisions Ceph RGW or AWS S3 (the shared buckets, a dedicated pair, per-tenant and per-role identities
 * scoped to the tenant's prefixes, and the two over-broad negative-fixture identities), a backend file naming environment variables is
 * written, and the whole external suite runs from that file. Labelled a SMOKE TEST: never release evidence. BLOCKED (skipped) when the
 * pinned digest cannot be verified; the smoke job's verdict reports BLOCKED from {@link StorageConformanceSeaweedSmokeTest}.
 */
@Testcontainers(disabledWithoutDocker = true)
class StorageConformanceExternalSeaweedTest extends StorageConformanceExternalTest {
    static final String ENV = "ci";
    GenericContainer<?> seaweed;
    static String hex(int bytes) {
        byte[] x = new byte[bytes];
        new SecureRandom().nextBytes(x);
        return HexFormat.of().formatHex(x);
    }
    @Override
    ExternalBackend config() throws Exception {
        String reference = DigestGate.ledgerReference().orElse(null);
        String blocked;
        try {
            blocked = reference == null ? "no digest-pinned SeaweedFS row" : DigestGate.verify(reference, DigestGate.pullAndInspect(reference));
        } catch (Exception e) {
            blocked = "the pinned image could not be pulled (" + e.getClass().getSimpleName() + ")";
        }
        Assumptions.assumeTrue(blocked == null, "BLOCKED: " + blocked);
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID d = UUID.randomUUID();
        String raw = "autoreliance-raw-" + ENV;
        String text = "autoreliance-text-" + ENV;
        String rawD = raw + "-" + d;
        String textD = text + "-" + d;
        Map<String, List<String>> actions = new LinkedHashMap<>();
        actions.put("admin", List.of("Admin", "Read", "Write", "List", "Tagging"));
        for (var t : Map.of("a", a, "b", b).entrySet()) {
            UUID id = t.getValue();
            actions.put("legacy-integration:" + t.getKey(), List.of("Read:" + raw + "/" + id + "/raw/*", "Write:" + raw + "/" + id + "/raw/*",
                    "List:" + raw + "/" + id + "/raw/*", "Read:" + text + "/" + id + "/text/*", "Write:" + text + "/" + id + "/text/*",
                    "List:" + text + "/" + id + "/text/*"));
            actions.put("data-readiness:" + t.getKey(), List.of("Read:" + text + "/" + id + "/text/*"));
        }
        actions.put("legacy-integration:dedicated", List.of("Read:" + rawD, "Write:" + rawD, "List:" + rawD, "Read:" + textD, "Write:" + textD,
                "List:" + textD));
        actions.put("data-readiness:dedicated", List.of("Read:" + textD + "/" + d + "/text/*"));
        actions.put("negative:data-readiness-over-broad", List.of("Read:" + raw, "List:" + raw, "Read:" + text, "Write:" + text));
        actions.put("negative:tenant-b-over-broad", List.of("Read:" + text + "/" + a + "/text/*"));
        JsonMapper json = JsonMapper.builder().build();
        ObjectNode identities = json.createObjectNode();
        ArrayNode ids = identities.putArray("identities");
        ObjectNode file = json.createObjectNode().put("name", "seaweedfs-external-mode").put("production", false).put("smokeTest", true)
                .put("region", "us-east-1").put("pathStyle", true).put("prefixPolicies", true).put("env", ENV);
        file.putObject("tenants").put("a", a.toString()).put("b", b.toString()).put("dedicated", d.toString());
        ObjectNode credentials = file.putObject("credentials");
        Map<String, String> environment = new HashMap<>();
        StorageCredentials admin = null;
        int n = 0;
        for (var e : actions.entrySet()) {
            StorageCredentials c = new StorageCredentials("AK" + hex(10), hex(20));
            ObjectNode id = ids.addObject().put("name", e.getKey().replace(':', '-'));
            id.putArray("credentials").addObject().put("accessKey", c.accessKeyId()).put("secretKey", c.secretAccessKey());
            ArrayNode acts = id.putArray("actions");
            e.getValue().forEach(acts::add);
            if (e.getKey().equals("admin")) {
                admin = c;
                continue;
            }
            n++;
            environment.put("CONFORMANCE_KEY_" + n, c.accessKeyId());
            environment.put("CONFORMANCE_SECRET_" + n, c.secretAccessKey());
            credentials.putObject(e.getKey()).put("accessKeyIdEnv", "CONFORMANCE_KEY_" + n).put("secretAccessKeyEnv", "CONFORMANCE_SECRET_" + n);
        }
        seaweed = new GenericContainer<>(DockerImageName.parse(reference)).withCopyToContainer(Transferable.of(identities.toPrettyString()), "/cfg/s3.json")
                .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333", "-s3.config=/cfg/s3.json", "-master.volumeSizeLimitMB=16", "-volume.max=100")
                .withExposedPorts(8333).waitingFor(Wait.forListeningPort());
        seaweed.start();
        file.put("endpoint", "http://" + seaweed.getHost() + ":" + seaweed.getMappedPort(8333));
        Path path = Files.writeString(Files.createTempFile("storage-backend-", ".json"), file.toPrettyString());
        ExternalBackend loaded = ExternalBackend.load(path, environment::get);
        Files.delete(path);
        try (S3Client s3 = StoreChecks.raw(loaded.settings(), admin)) {
            long deadline = System.nanoTime() + 90_000_000_000L;
            for (String bucket : List.of(raw, text, rawD, textD)) {
                while (true) {
                    try {
                        s3.createBucket(r -> r.bucket(bucket));
                        break;
                    } catch (RuntimeException e) {
                        if (System.nanoTime() > deadline) {
                            throw e;
                        }
                        Thread.sleep(1000);
                    }
                }
            }
        }
        return loaded;
    }
    @Override
    void release() {
        if (seaweed != null) {
            seaweed.stop();
        }
    }
}
