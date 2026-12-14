package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * Task 7.12c: the shared layout vectors ({@code libs/test-vectors/storage-layout.json}) through the legacy-integration
 * {@link LayoutResolver}. The data-readiness resolver runs the same file ({@code tests/test_storage_layout_vectors.py}), so both contexts
 * resolve the same dedicated bucket for a tenant, and refuse the same invalid entries naming the same field.
 */
class StorageLayoutVectorsTest {
    static final Path FILE = Path.of("").toAbsolutePath().getParent().getParent().resolve("libs/test-vectors/storage-layout.json");
    @Test
    void everyVectorResolvesAsExpected() throws Exception {
        JsonNode root = JsonMapper.builder().build().readTree(Files.readString(FILE));
        assertThat(root.get("fictional").asBoolean()).isTrue();
        int n = 0;
        for (JsonNode c : root.get("cases")) {
            String name = c.get("name").asString();
            UUID tenant = UUID.fromString(c.get("tenantId").asString());
            Map<String, String> fields = null;
            if (!c.get("entry").isNull()) {
                fields = new LinkedHashMap<>();
                for (Map.Entry<String, JsonNode> f : c.get("entry").properties()) {
                    fields.put(f.getKey(), f.getValue().asString());
                }
            }
            LayoutResolver.Entry entry = fields == null ? null : new LayoutResolver.Entry(fields, 1);
            JsonNode expected = c.get("expected");
            if (expected.has("invalid")) {
                String field = expected.get("invalid").asString();
                assertThatThrownBy(() -> new LayoutResolver(c.get("env").asString(), List.of(tenant), t -> entry, Clock.systemUTC())).as(name)
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining(tenant.toString()).hasMessageContaining(field);
            } else {
                TenantLayout layout = new LayoutResolver(c.get("env").asString(), List.of(tenant), t -> entry, Clock.systemUTC()).layout(tenant);
                assertThat(layout.layout().value).as(name).isEqualTo(expected.get("layout").asString());
                assertThat(layout.bucket(BucketRole.RAW)).as(name).isEqualTo(expected.get("raw").asString());
                assertThat(layout.bucket(BucketRole.TEXT)).as(name).isEqualTo(expected.get("text").asString()).hasSizeLessThanOrEqualTo(63);
            }
            n++;
        }
        assertThat(n).isGreaterThanOrEqualTo(10);
    }
}
