package com.autoreliance.tenancy;

import static com.autoreliance.tenancy.Tokens.TENANT_A;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.autoreliance.tenancy.PrincipalVerificationException.Reason;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.core.VaultTemplate;
import org.springframework.vault.support.VaultMount;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 4.4 Testcontainers test (the Vault image of platform/docker-compose.yml, dev server) of the full signing path:
 * the Internal_Principal is signed by the Vault transit ed25519 key (as the gateway will), and the verifier reads the
 * public keys from Vault through Spring Vault, including after a key rotation.
 */
class VaultTransitPublicKeysTest {

    static final String AUD = "release-assurance";
    static GenericContainer<?> vault;
    static VaultTemplate template;

    @BeforeAll
    static void start() throws Exception {
        String rootToken = UUID.randomUUID().toString();
        vault = new GenericContainer<>(DockerImageName.parse(Tokens.composeImage("vault"))).withEnv("VAULT_DEV_ROOT_TOKEN_ID", rootToken)
                .withEnv("VAULT_DEV_LISTEN_ADDRESS", "0.0.0.0:8200").withExposedPorts(8200)
                .waitingFor(Wait.forHttp("/v1/sys/health").forStatusCode(200));
        vault.start();
        VaultEndpoint endpoint = VaultEndpoint.create(vault.getHost(), vault.getMappedPort(8200));
        endpoint.setScheme("http");
        template = new VaultTemplate(endpoint, new TokenAuthentication(rootToken));
        template.opsForSys().mount("transit", VaultMount.create("transit"));
        template.write("transit/keys/internal-principal", Map.of("type", "ed25519"));
    }

    @AfterAll
    static void stop() {
        if (vault != null) {
            vault.stop();
        }
    }

    /** Signs like the gateway: transit/sign over the JWS signing input; the signature is vault:v<N>:<base64>. */
    static String signWithVault(ObjectNode claims) {
        ObjectNode header = Tokens.MAPPER.createObjectNode();
        header.put("alg", "EdDSA");
        header.put("typ", "JWT");
        var keys = template.read("transit/keys/internal-principal").getData();
        String latest = String.valueOf(keys.get("latest_version"));
        header.put("kid", "internal-principal:" + latest);
        String input = Tokens.b64(Tokens.MAPPER.writeValueAsBytes(header)) + "." + Tokens.b64(Tokens.MAPPER.writeValueAsBytes(claims));
        var signed = template.write("transit/sign/internal-principal",
                Map.of("input", Base64.getEncoder().encodeToString(input.getBytes(StandardCharsets.US_ASCII))));
        String sig = (String) signed.getData().get("signature");
        assertThat(sig).startsWith("vault:v" + latest + ":");
        return input + "." + Tokens.b64(Base64.getDecoder().decode(sig.substring(sig.lastIndexOf(':') + 1)));
    }

    @Test
    void aVaultSignedPrincipalVerifiesWithTheKeysReadFromVaultAcrossARotation() throws Exception {
        VaultTransitPublicKeys keys = new VaultTransitPublicKeys(template, "transit", "internal-principal", Duration.ZERO, Clock.systemUTC());
        PrincipalVerifier verifier = new PrincipalVerifier(keys);
        String v1 = signWithVault(Tokens.tenantClaims(TENANT_A, AUD));
        assertThat(verifier.verify(v1, AUD)).isInstanceOf(TenantPrincipal.class);

        template.write("transit/keys/internal-principal/rotate", Map.of());
        String v2 = signWithVault(Tokens.tenantClaims(TENANT_A, AUD));
        assertThat(v2.substring(0, v2.indexOf('.'))).isNotEqualTo(v1.substring(0, v1.indexOf('.')));
        assertThat(verifier.verify(v2, AUD)).as("the new version is fetched on its first use").isInstanceOf(TenantPrincipal.class);
        assertThat(verifier.verify(v1, AUD)).as("the previous version still verifies").isInstanceOf(TenantPrincipal.class);
    }

    @Test
    void aLocallySignedTokenUnderAVaultKidIsRejected() {
        PrincipalVerifier verifier = new PrincipalVerifier(VaultTransitPublicKeys.internalPrincipal(template));
        String forged = Tokens.generate("internal-principal:1").tenantToken(TENANT_A, AUD);
        assertThatThrownBy(() -> verifier.verify(forged, AUD)).isInstanceOfSatisfying(PrincipalVerificationException.class,
                e -> assertThat(e.reason()).isEqualTo(Reason.BAD_SIGNATURE));
        String otherKey = Tokens.generate("another-key:1").tenantToken(TENANT_A, AUD);
        assertThatThrownBy(() -> verifier.verify(otherKey, AUD)).isInstanceOfSatisfying(PrincipalVerificationException.class,
                e -> assertThat(e.reason()).isEqualTo(Reason.UNKNOWN_KEY));
    }
}
