package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * The shared object-key vectors ({@code libs/test-vectors/storage-key-check.json}) through {@link ObjectKeys#check}. The Python text-object
 * check of data-readiness runs the same file ({@code tests/test_storage_key_vectors.py}): both refuse the same invalid keys (an empty,
 * {@code .}, or {@code ..} segment, a backslash, a control character, more than 1024 characters, the bare prefix, another tenant's or
 * role's prefix) and accept the same valid ones. The one difference that remains on purpose, {@code pythonStricter}, is a key under
 * {@code <tenantId>/<role>/} but outside {@code documents/}: this check accepts it (Property 33), the Python one reads documents only.
 */
class ObjectKeyVectorsTest {
    static final Path FILE = Path.of("").toAbsolutePath().getParent().getParent().resolve("libs/test-vectors/storage-key-check.json");
    static JsonNode vectors() throws Exception {
        return JsonMapper.builder().build().readTree(Files.readString(FILE));
    }
    static TenantLayout layout(JsonNode v) {
        UUID tenant = UUID.fromString(v.get("tenantId").asString());
        return new LayoutResolver(v.get("env").asString(), List.of(tenant), t -> null, Clock.systemUTC()).layout(tenant);
    }
    @Test
    void everyValidKeyIsAcceptedAndEveryInvalidKeyIsRefused() throws Exception {
        JsonNode v = vectors();
        assertThat(v.get("fictional").asBoolean()).isTrue();
        TenantLayout layout = layout(v);
        BucketRole role = BucketRole.TEXT;
        assertThat(v.get("role").asString()).isEqualTo(role.segment);
        for (JsonNode c : v.get("valid")) {
            String key = c.get("key").asString();
            ObjectKeys.check(layout, role, key);
            ObjectKeys.check(layout, role, new ObjectLocation(layout.bucket(role), key));
        }
        for (JsonNode c : v.get("invalid")) {
            String key = c.get("key").asString();
            assertThatThrownBy(() -> ObjectKeys.check(layout, role, key)).as(c.get("name").asString()).isInstanceOf(StorageException.Refused.class)
                    .satisfies(e -> assertThat(((StorageException) e).code()).isEqualTo("KEY_NOT_TENANTS"));
        }
        assertThat(v.get("valid").size()).isGreaterThanOrEqualTo(8);
        assertThat(v.get("invalid").size()).isGreaterThanOrEqualTo(20);
    }
    @Test
    void theKeysOutsideDocumentsThatOnlyPythonRefusesAreAcceptedHere() throws Exception {
        JsonNode v = vectors();
        TenantLayout layout = layout(v);
        assertThat(v.get("pythonStricter").size()).isPositive();
        for (JsonNode c : v.get("pythonStricter")) {
            ObjectKeys.check(layout, BucketRole.TEXT, c.get("key").asString());
        }
    }
}
