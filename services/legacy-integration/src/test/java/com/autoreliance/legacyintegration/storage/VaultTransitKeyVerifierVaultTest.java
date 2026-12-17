package com.autoreliance.legacyintegration.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
 * Open item 6: {@link VaultTransitKeyVerifier} against Vault in dev mode (the image pinned in platform/docker-compose.yml) with Transit
 * enabled and a token whose policy is the compose policy of legacy-integration, read from platform/vault/init.sh. A usable tenant key passes;
 * an exportable key, a key that allows plaintext backup, and a missing key are refused; the token reads key metadata only and can neither
 * encrypt nor decrypt, nor read a key outside {@code autoreliance-*}. All tenants and keys are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class VaultTransitKeyVerifierVaultTest {
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    static final String ROOT = UUID.randomUUID().toString();
    static final UUID GOOD = UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
    static final UUID EXPORTABLE = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final UUID BACKUP = UUID.fromString("11111111-2222-4333-8444-555555555555");
    static final UUID MISSING = UUID.fromString("66666666-7777-4888-8999-aaaaaaaaaaaa");
    static final EncryptionSettings SETTINGS = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null,
            null, Duration.ofSeconds(5), EncryptionSettings.Provider.VAULT_TRANSIT, null);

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
        cli("secrets", "enable", "transit");
        cli("write", "-f", "transit/keys/" + VaultTransitKeyVerifier.keyName(GOOD), "type=aes256-gcm96");
        cli("write", "-f", "transit/keys/" + VaultTransitKeyVerifier.keyName(EXPORTABLE), "type=aes256-gcm96", "exportable=true");
        cli("write", "-f", "transit/keys/" + VaultTransitKeyVerifier.keyName(BACKUP), "type=aes256-gcm96", "exportable=true", "allow_plaintext_backup=true");
        cli("write", "-f", "transit/keys/outside-the-prefix", "type=aes256-gcm96");
        vault.copyFileToContainer(Transferable.of(composePolicy(), 0644), "/tmp/legacy-integration.hcl");
        cli("policy", "write", "legacy-integration", "/tmp/legacy-integration.hcl");
        serviceToken = cli("token", "create", "-policy=legacy-integration", "-field=token");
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
    void aUsableTenantKeyPasses() {
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(serviceVault(), SETTINGS)) {
            assertThatCode(() -> verifier.verify(GOOD, VaultTransitKeyVerifier.keyName(GOOD))).doesNotThrowAnyException();
        }
    }

    @Test
    void anExportableKeyIsRefused() {
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(serviceVault(), SETTINGS)) {
            assertThatThrownBy(() -> verifier.verify(EXPORTABLE, VaultTransitKeyVerifier.keyName(EXPORTABLE))).hasMessageContaining("exportable");
        }
    }

    @Test
    void aKeyThatAllowsPlaintextBackupIsRefused() {
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(serviceVault(), SETTINGS)) {
            assertThatThrownBy(() -> verifier.verify(BACKUP, VaultTransitKeyVerifier.keyName(BACKUP))).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void aMissingKeyIsRefused() {
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(serviceVault(), SETTINGS)) {
            assertThatThrownBy(() -> verifier.verify(MISSING, VaultTransitKeyVerifier.keyName(MISSING))).hasMessageContaining("does not exist");
        }
    }

    @Test
    void aWrongMountIsRefused() {
        EncryptionSettings wrong = new EncryptionSettings(EncryptionSettings.Mode.SSE_KMS, EncryptionSettings.KeyStrategy.PER_TENANT, null, null,
                Duration.ofSeconds(5), EncryptionSettings.Provider.VAULT_TRANSIT, "not-mounted");
        try (VaultTransitKeyVerifier verifier = new VaultTransitKeyVerifier(serviceVault(), wrong)) {
            assertThatThrownBy(() -> verifier.verify(GOOD, VaultTransitKeyVerifier.keyName(GOOD))).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void theServiceTokenReadsKeyMetadataOnly() {
        VaultTemplate vaultTemplate = serviceVault();
        String key = "transit/%s/" + VaultTransitKeyVerifier.keyName(GOOD);
        assertThat(vaultTemplate.read(key.formatted("keys")).getData()).containsEntry("exportable", false);
        for (String operation : List.of("encrypt", "decrypt", "datakey/plaintext")) {
            assertThatThrownBy(() -> vaultTemplate.write(key.formatted(operation), Map.of("plaintext", "ZmljdGlvbmFs"))).as(operation).hasMessageContaining("403");
        }
        assertThatThrownBy(() -> vaultTemplate.read("transit/export/encryption-key/" + VaultTransitKeyVerifier.keyName(EXPORTABLE))).hasMessageContaining("403");
        assertThatThrownBy(() -> vaultTemplate.write("transit/keys/" + VaultTransitKeyVerifier.keyName(GOOD) + "/config", Map.of("deletion_allowed", true)))
                .hasMessageContaining("403");
    }

    @Test
    void aKeyOutsideTheTenantPrefixIsDeniedToTheServiceToken() {
        assertThatThrownBy(() -> serviceVault().read("transit/keys/outside-the-prefix")).hasMessageContaining("403");
    }
}
