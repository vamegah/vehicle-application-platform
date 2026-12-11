package com.autoreliance.legacyintegration.storage.conformance;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Task 7.9d unit tests (no Docker) of the external-backend file: a complete file loads with the credentials from the named environment
 * variables; a missing item, an http endpoint for a backend declared production, a secret written into the file, an unset variable, or
 * an unknown credential is refused with every problem listed; without the variable nothing runs.
 */
class ExternalBackendTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    @TempDir
    Path dir;
    final Map<String, String> environment = new HashMap<>();
    ObjectNode complete() {
        ObjectNode f = JSON.createObjectNode().put("name", "ceph-rgw-staging").put("production", true).put("endpoint", "https://rgw.example.invalid")
                .put("region", "default").put("pathStyle", true).put("prefixPolicies", true).put("env", "stg");
        f.putObject("tenants").put("a", UUID.randomUUID().toString()).put("b", UUID.randomUUID().toString()).put("dedicated", UUID.randomUUID().toString());
        ObjectNode creds = f.putObject("credentials");
        int n = 0;
        for (String key : ExternalBackend.REQUIRED) {
            n++;
            creds.putObject(key).put("accessKeyIdEnv", "K_" + n).put("secretAccessKeyEnv", "S_" + n);
            environment.put("K_" + n, "FICTIONALKEY" + n);
            environment.put("S_" + n, "fictional-secret-" + n);
        }
        return f;
    }
    ExternalBackend load(ObjectNode f) throws Exception {
        return ExternalBackend.load(Files.writeString(dir.resolve(UUID.randomUUID() + ".json"), f.toPrettyString()), environment::get);
    }
    @Test
    void aCompleteFileLoadsWithTheCredentialsFromTheNamedVariables() throws Exception {
        ExternalBackend b = load(complete());
        assertThat(b.name()).isEqualTo("ceph-rgw-staging");
        assertThat(b.backend().prefixPolicies()).isTrue();
        assertThat(b.settings().endpoint().toString()).isEqualTo("https://rgw.example.invalid");
        assertThat(b.credentials()).containsOnlyKeys(ExternalBackend.REQUIRED);
        assertThat(b.credential("legacy-integration:a").accessKeyId()).isEqualTo("FICTIONALKEY1");
        assertThat(b.credential("legacy-integration:a").secretAccessKey()).isEqualTo("fictional-secret-1");
    }
    @Test
    void everyProblemIsRefusedAndListed() throws Exception {
        ObjectNode missing = complete();
        ((ObjectNode) missing.get("credentials")).remove("negative:tenant-b-over-broad");
        missing.remove("prefixPolicies");
        assertThatThrownBy(() -> load(missing)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("credentials.negative:tenant-b-over-broad: missing").hasMessageContaining("prefixPolicies: required");
        ObjectNode http = complete().put("endpoint", "http://rgw.example.invalid");
        assertThatThrownBy(() -> load(http)).hasMessageContaining("a backend declared production is reached over https");
        ObjectNode secret = complete();
        ((ObjectNode) secret.get("credentials").get("data-readiness:a")).put("secretAccessKey", "written-into-the-file");
        assertThatThrownBy(() -> load(secret)).hasMessageContaining("a secret is never written into the file");
        ObjectNode literal = complete();
        ((ObjectNode) literal.get("credentials").get("data-readiness:b")).put("accessKeyIdEnv", "AKIAFICTIONAL/not a variable");
        assertThatThrownBy(() -> load(literal)).hasMessageContaining("the name of an environment variable");
        ObjectNode unknown = complete();
        ((ObjectNode) unknown.get("credentials")).putObject("legacy-integration:c").put("accessKeyIdEnv", "X").put("secretAccessKeyEnv", "Y");
        assertThatThrownBy(() -> load(unknown)).hasMessageContaining("not a credential of the suite");
        ObjectNode same = complete();
        ((ObjectNode) same.get("tenants")).put("b", same.get("tenants").get("a").asString());
        assertThatThrownBy(() -> load(same)).hasMessageContaining("three different tenants");
        ObjectNode unset = complete();
        environment.remove("S_3");
        assertThatThrownBy(() -> load(unset)).hasMessageContaining("are not both set").satisfies(e -> assertThat(e.getMessage()).doesNotContain("fictional-secret"));
    }
    @Test
    void withoutTheVariableNothingRuns() throws Exception {
        assertThat(ExternalBackend.fromEnvironment(k -> null)).isEmpty();
        assertThat(ExternalBackend.fromEnvironment(k -> " ")).isEmpty();
    }
}
