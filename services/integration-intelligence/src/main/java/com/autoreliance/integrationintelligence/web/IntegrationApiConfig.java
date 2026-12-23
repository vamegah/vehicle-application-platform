package com.autoreliance.integrationintelligence.web;

import com.autoreliance.api.CursorCodec;
import com.autoreliance.api.CursorKeys;
import com.autoreliance.integrationintelligence.IntegrationIntelligencePersistence;
import com.autoreliance.integrationintelligence.facts.GraphFactsReader;
import com.autoreliance.integrationintelligence.graph.DependencyGraphRepository;
import com.autoreliance.integrationintelligence.graph.IntegrationGraphConfig;
import com.autoreliance.tenancy.PrincipalFilter;
import com.autoreliance.tenancy.PrincipalVerifier;
import com.autoreliance.tenancy.PublicKeySource;
import com.autoreliance.tenancy.VaultTransitPublicKeys;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.core.VaultTemplate;

/**
 * Wiring of the integration-intelligence REST API (task 9.4). Every request under {@value #BASE}/ passes the shared {@link PrincipalFilter}
 * (audience {@value #AUDIENCE}); only the internal health probe is open. The filter is registered for this context's base path only,
 * because the integration-config deployable serves configuration-assurance from the same servlet container. The Internal_Principal is
 * verified against the public keys of the Vault transit key {@code internal-principal}, read through the token at
 * {@code AUTORELIANCE_VAULT_AUTH_FILE} on {@code VAULT_ADDR}; without Vault there are no keys and every tenant route answers 401 (fail
 * closed). Tests supply a {@link PublicKeySource} bean instead. Bean names carry the context's name, so they cannot collide with
 * configuration-assurance's in the shared deployable.
 */
@Configuration(proxyBeanMethods = false)
public class IntegrationApiConfig {

    private static final Logger LOG = LoggerFactory.getLogger(IntegrationApiConfig.class);
    public static final String AUDIENCE = "integration-intelligence";
    public static final String BASE = "/api/v1/integration-intelligence";
    public static final String HEALTH_PATH = BASE + "/health";
    public static final String VERIFIER = "integrationPrincipalVerifier";
    public static final String CURSORS = "integrationCursorCodec";

    @Bean
    public RejectionAudit integrationRejectionAudit(@Qualifier(IntegrationIntelligencePersistence.DATA_SOURCE) DataSource dataSource) {
        return new RejectionAudit(dataSource, Clock.systemUTC());
    }

    @Bean(name = VERIFIER)
    public PrincipalVerifier integrationPrincipalVerifier(ObjectProvider<PublicKeySource> keys, Environment env) {
        PublicKeySource source = keys.getIfAvailable(() -> {
            VaultTemplate vault = vault(env);
            if (vault == null) {
                LOG.warn("no Vault is configured: the Internal_Principal cannot be verified and every integration-intelligence route answers 401");
                return PublicKeySource.of(Map.of());
            }
            return VaultTransitPublicKeys.internalPrincipal(vault);
        });
        return new PrincipalVerifier(source);
    }

    /**
     * The list cursors' codec (task 9.11a): signed with the keys at {@code kv/platform/api/cursor-signing}, read once through the deployable's
     * token. Without Vault no principal verifies, so no cursor is ever issued or read; an ephemeral key keeps the bean well-defined.
     */
    @Bean(name = CURSORS)
    public CursorCodec integrationCursorCodec(Environment env) {
        VaultTemplate vault = vault(env);
        if (vault != null) {
            return CursorKeys.fromVault(vault);
        }
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return new CursorCodec(Map.of("ephemeral", key), "ephemeral", CursorCodec.DEFAULT_TTL, Clock.systemUTC());
    }

    @Bean
    @ConditionalOnProperty(name = IntegrationGraphConfig.PREFIX + ".uri")
    public GraphFactsReader graphFactsReader(DependencyGraphRepository graph) {
        return new GraphFactsReader(graph);
    }

    @Bean
    public FilterRegistrationBean<PrincipalFilter> integrationPrincipalFilter(@Qualifier(VERIFIER) PrincipalVerifier verifier, RejectionAudit audit) {
        FilterRegistrationBean<PrincipalFilter> registration = new FilterRegistrationBean<>(new PrincipalFilter(verifier, AUDIENCE, Set.of(HEALTH_PATH),
                audit));
        registration.setName("integrationPrincipalFilter");
        registration.addUrlPatterns(BASE + "/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        return registration;
    }

    /** A Vault client for {@code VAULT_ADDR} with the token from {@code AUTORELIANCE_VAULT_AUTH_FILE}, or null when either is unset. */
    static VaultTemplate vault(Environment env) {
        String address = env.getProperty("VAULT_ADDR");
        String tokenFile = env.getProperty("AUTORELIANCE_VAULT_AUTH_FILE");
        if (address == null || tokenFile == null) {
            return null;
        }
        try {
            String token = Files.readString(Path.of(tokenFile), StandardCharsets.US_ASCII).strip();
            if (token.isEmpty()) {
                throw new IllegalStateException("the Vault token file is empty");
            }
            return new VaultTemplate(VaultEndpoint.from(URI.create(address)), new TokenAuthentication(token));
        } catch (IOException e) {
            throw new IllegalStateException("the Vault token file could not be read", e);
        }
    }
}
