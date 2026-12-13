package com.autoreliance.legacyintegration.storageconfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.core.VaultTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
/**
 * Task 7.7b: {@link VaultStorageSecrets} against Vault in dev mode (the image pinned in platform/docker-compose.yml) with a token whose
 * policy is the compose policy of legacy-integration, read from platform/vault/init.sh. The settings, the tenant's read-write credential,
 * and the layout entry with its KV version are read; a missing entry is null; the data-readiness credential and the storage admin path are
 * denied. All values are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class VaultStorageSecretsTest {
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    static final String ROOT = UUID.randomUUID().toString();
    static final UUID TENANT = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID OTHER = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static GenericContainer<?> vault;
    static String serviceToken;
    static String composePolicy() throws Exception {
        String init = Files.readString(REPO.resolve("platform/vault/init.sh"));
        Matcher m = Pattern.compile("vault policy write legacy-integration - >/dev/null <<'EOF'\\R(.*?)\\REOF", Pattern.DOTALL).matcher(init);
        if (!m.find()) {
            throw new IllegalStateException("no legacy-integration policy in platform/vault/init.sh");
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
    @BeforeAll
    static void start() throws Exception {
        vault = new GenericContainer<>(DockerImageName.parse(GarageTestStore.composeImage("vault"))).withExposedPorts(8200)
                .withEnv("VAULT_DEV_ROOT_TOKEN_ID", ROOT).withEnv("VAULT_DEV_LISTEN_ADDRESS", "0.0.0.0:8200").withCommand("server", "-dev")
                .waitingFor(Wait.forHttp("/v1/sys/health").forStatusCode(200));
        vault.start();
        cli("secrets", "enable", "-path=kv", "kv-v2");
        vault.copyFileToContainer(Transferable.of(composePolicy(), 0644), "/tmp/legacy-integration.hcl");
        cli("policy", "write", "legacy-integration", "/tmp/legacy-integration.hcl");
        serviceToken = cli("token", "create", "-policy=legacy-integration", "-field=token");
        cli("kv", "put", "-mount=kv", "platform/storage/settings", "endpoint=http://garage:3900", "region=garage", "pathStyle=true");
        cli("kv", "put", "-mount=kv", "tenants/" + TENANT + "/storage/legacy-integration", "accessKeyId=GKFICTIONAL1", "secretAccessKey=fictional-rw-secret");
        cli("kv", "put", "-mount=kv", "tenants/" + TENANT + "/storage/data-readiness", "accessKeyId=GKFICTIONAL2", "secretAccessKey=fictional-ro-secret");
        cli("kv", "put", "-mount=kv", "platform/storage/admin", "accessKeyId=GKFICTIONAL3", "secretAccessKey=fictional-admin-secret");
        cli("kv", "put", "-mount=kv", "tenants/" + TENANT + "/storage/layout", "storage.layout=shared");
        cli("kv", "put", "-mount=kv", "tenants/" + TENANT + "/storage/layout", "storage.layout=dedicated", "storage.layout.reason=cost-allocation",
                "storage.layout.approval-ref=DEC-2026-12-08-fictional-9", "storage.layout.approved-at=2026-12-08");
    }
    @AfterAll
    static void stop() {
        if (vault != null) {
            vault.stop();
        }
    }
    static VaultTemplate serviceVault() {
        return new VaultTemplate(VaultEndpoint.from(URI.create("http://" + vault.getHost() + ":" + vault.getMappedPort(8200))),
                new TokenAuthentication(serviceToken));
    }
    @Test
    void theServiceTokenReadsTheSettingsItsCredentialAndTheVersionedLayout() {
        VaultStorageSecrets secrets = new VaultStorageSecrets(serviceVault());
        assertThat(secrets.settings()).isEqualTo(new StorageSettings(URI.create("http://garage:3900"), "garage", true));
        StorageCredentials credentials = secrets.credential(TENANT);
        assertThat(credentials.accessKeyId()).isEqualTo("GKFICTIONAL1");
        assertThat(credentials.secretAccessKey()).isEqualTo("fictional-rw-secret");
        LayoutResolver.Entry layout = secrets.layout(TENANT);
        assertThat(layout.version()).isEqualTo(2);
        assertThat(layout.fields()).containsEntry("storage.layout", "dedicated").containsEntry("storage.layout.reason", "cost-allocation")
                .containsEntry("storage.layout.approval-ref", "DEC-2026-12-08-fictional-9");
        assertThat(secrets.layout(OTHER)).as("no entry is the shared default").isNull();
        assertThat(secrets.credential(OTHER)).isNull();
    }
    @Test
    void theServiceTokenCannotReadTheDataReadinessCredentialOrTheStorageAdminCredential() throws Exception {
        var kv = serviceVault().opsForVersionedKeyValue("kv");
        for (String path : List.of("tenants/" + TENANT + "/storage/data-readiness", "platform/storage/admin")) {
            assertThatThrownBy(() -> kv.get(path)).as(path).hasMessageContaining("403");
        }
        assertThat(composePolicy()).doesNotContainPattern("create|update|delete|list|sudo");
    }
}
