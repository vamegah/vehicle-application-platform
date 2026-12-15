package com.autoreliance.legacyintegration.web;
import com.autoreliance.api.CursorCodec;
import com.autoreliance.api.CursorKeys;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.admincache.AdminCacheAudit;
import com.autoreliance.legacyintegration.connector.ConnectorRuntimeConfig;
import com.autoreliance.tenancy.PrincipalFilter;
import com.autoreliance.tenancy.PrincipalVerifier;
import com.autoreliance.tenancy.PublicKeySource;
import com.autoreliance.tenancy.Rejection;
import com.autoreliance.tenancy.VaultTransitPublicKeys;
import java.io.IOException;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.vault.core.VaultTemplate;
/**
 * Wiring of the REST API (task 7.6). Every request passes the shared {@link PrincipalFilter} (audience {@code legacy-integration}); only the
 * internal health probe is open. The Internal_Principal is verified against the public keys of the Vault transit key
 * {@code internal-principal}, and cursors are signed with the keys at {@code kv/platform/api/cursor-signing}; both are read through the
 * legacy-integration token ({@code VAULT_ADDR}, {@code AUTORELIANCE_VAULT_AUTH_FILE}) and cached. Without Vault there are no keys, so
 * every tenant route answers 401 (fail closed). Tests supply a {@link PublicKeySource} bean instead, and use the ephemeral cursor key.
 * Task 7.17: a rejection on an {@code /admin/} route (the layout cache endpoint) is the operator audit event of {@link AdminCacheAudit},
 * whose failure the principal filter answers 503; every other rejection goes to {@link RejectionAudit}.
 */
@Configuration(proxyBeanMethods = false)
public class ApiConfig {
    private static final Logger LOG = LoggerFactory.getLogger(ApiConfig.class);
    public static final String AUDIENCE = "legacy-integration";
    public static final String HEALTH_PATH = "/api/v1/legacy-integration/health";
    @Bean
    public RejectionAudit rejectionAudit(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource) {
        return new RejectionAudit(dataSource, Clock.systemUTC());
    }
    @Bean
    public PrincipalVerifier principalVerifier(ObjectProvider<PublicKeySource> keys, Environment env) {
        PublicKeySource source = keys.getIfAvailable(() -> {
            VaultTemplate vault = vault(env);
            if (vault == null) {
                LOG.warn("no Vault is configured: the Internal_Principal cannot be verified and every tenant route answers 401");
                return PublicKeySource.of(Map.of());
            }
            return VaultTransitPublicKeys.internalPrincipal(vault);
        });
        return new PrincipalVerifier(source);
    }
    @Bean
    public CursorCodec cursorCodec(Environment env) {
        VaultTemplate vault = vault(env);
        if (vault != null) {
            return CursorKeys.fromVault(vault);
        }
        // Without Vault no principal verifies, so no cursor is ever issued or read; an ephemeral key keeps the bean well-defined.
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return new CursorCodec(Map.of("ephemeral", key), "ephemeral", CursorCodec.DEFAULT_TTL, Clock.systemUTC());
    }
    @Bean
    public FilterRegistrationBean<PrincipalFilter> principalFilter(PrincipalVerifier verifier, RejectionAudit audit, AdminCacheAudit adminAudit) {
        Rejection.Listener listener = r -> {
            if (r.route().startsWith("/admin/")) {
                adminAudit.rejected(r);
            } else {
                audit.rejected(r);
            }
        };
        FilterRegistrationBean<PrincipalFilter> registration = new FilterRegistrationBean<>(new PrincipalFilter(verifier, AUDIENCE, Set.of(HEALTH_PATH),
                listener));
        registration.addUrlPatterns("/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        return registration;
    }
    private static VaultTemplate vault(Environment env) {
        if (env.getProperty("VAULT_ADDR") == null || env.getProperty("AUTORELIANCE_VAULT_AUTH_FILE") == null) {
            return null;
        }
        try {
            return ConnectorRuntimeConfig.vault(env);
        } catch (IOException e) {
            throw new IllegalStateException("the Vault token file could not be read", e);
        }
    }
}
