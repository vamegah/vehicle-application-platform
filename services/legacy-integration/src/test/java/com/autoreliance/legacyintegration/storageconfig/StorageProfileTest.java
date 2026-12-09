package com.autoreliance.legacyintegration.storageconfig;
import static org.assertj.core.api.Assertions.assertThat;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.storage.GarageTestStore;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.S3StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageProvider;
import com.autoreliance.legacyintegration.storage.StorageSecrets;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import com.autoreliance.testsupport.postgres.BootstrappedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.testcontainers.junit.jupiter.Testcontainers;
/**
 * Task 7.7b: the production and the local profile instantiate the same adapter class, {@link S3StorageProvider}, as the only
 * StorageProvider bean, under the shared and the dedicated layout (only the Vault values differ); without {@code autoreliance.env} there is
 * no StorageProvider bean; a dedicated entry without a reason fails startup. Garage and PostgreSQL from Testcontainers; the Vault values
 * come from a fake {@link StorageSecrets} bean. All values are fictional.
 */
@Testcontainers(disabledWithoutDocker = true)
class StorageProfileTest {
    static final UUID SHARED = UUID.fromString("6b6b6b6b-0000-4000-8000-000000000001");
    static final UUID DEDICATED = UUID.fromString("6b6b6b6b-0000-4000-8000-000000000002");
    static GarageTestStore garage;
    static StorageCredentials credentials;
    static HikariDataSource contextDs;
    @BeforeAll
    static void start() throws Exception {
        garage = GarageTestStore.start();
        credentials = garage.createKey("legacy-integration-profile");
        garage.bucketsFor("legacy-integration-profile", "autoreliance-raw-ci", "autoreliance-text-ci", "autoreliance-raw-ci-" + DEDICATED,
                "autoreliance-text-ci-" + DEDICATED);
        BootstrappedPostgres pg = BootstrappedPostgres.shared();
        contextDs = new HikariDataSource();
        contextDs.setJdbcUrl(pg.jdbcUrl());
        contextDs.setUsername(LegacyIntegrationPersistence.SCHEMA);
        contextDs.setPassword(pg.credentialFor(LegacyIntegrationPersistence.SCHEMA));
        contextDs.setSchema(LegacyIntegrationPersistence.SCHEMA);
        new LegacyIntegrationPersistence().legacyIntegrationFlyway(contextDs).migrate();
    }
    @AfterAll
    static void stop() {
        if (contextDs != null) {
            contextDs.close();
        }
        if (garage != null) {
            garage.close();
        }
    }
    static StorageSecrets secrets(Map<String, String> dedicatedEntry) {
        return new StorageSecrets() {
            @Override
            public StorageSettings settings() {
                return garage.settings();
            }
            @Override
            public StorageCredentials credential(UUID tenantId) {
                return credentials;
            }
            @Override
            public LayoutResolver.Entry layout(UUID tenantId) {
                return tenantId.equals(DEDICATED) && dedicatedEntry != null ? new LayoutResolver.Entry(dedicatedEntry, 1) : null;
            }
        };
    }
    static ApplicationContextRunner runner(Map<String, String> dedicatedEntry) {
        return new ApplicationContextRunner().withUserConfiguration(StorageConfig.class)
                // A delegate, so closing one test context does not close the shared pool.
                .withBean(LegacyIntegrationPersistence.DATA_SOURCE, DataSource.class, () -> new DelegatingDataSource(contextDs))
                .withBean(StorageSecrets.class, () -> secrets(dedicatedEntry))
                .withPropertyValues("autoreliance.connectors.tenants=" + SHARED + "," + DEDICATED);
    }
    @Test
    void theProductionAndTheLocalProfileUseTheSameAdapterClassUnderBothLayouts() {
        Map<String, String> dedicated = Map.of("storage.layout", "dedicated", "storage.layout.reason", "retention-profile",
                "storage.layout.approval-ref", "DEC-FICTIONAL-11");
        for (Map<String, String> entry : new Map[] {null, dedicated}) {
            for (String profile : new String[] {"prod", "local"}) {
                runner(entry).withPropertyValues("spring.profiles.active=" + profile, "autoreliance.env=ci").run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getEnvironment().getActiveProfiles()).containsExactly(profile);
                    Map<String, StorageProvider> beans = context.getBeansOfType(StorageProvider.class);
                    assertThat(beans).hasSize(1);
                    StorageProvider provider = beans.values().iterator().next();
                    assertThat(provider.getClass()).isEqualTo(S3StorageProvider.class);
                    String expected = entry == null ? "autoreliance-raw-ci" : "autoreliance-raw-ci-" + DEDICATED;
                    assertThat(provider.locate(DEDICATED, com.autoreliance.legacyintegration.storage.BucketRole.RAW, DEDICATED + "/raw/documents/x")
                            .bucket()).isEqualTo(expected);
                });
            }
        }
    }
    @Test
    void withoutAnEnvironmentNameThereIsNoStorageProviderBean() {
        runner(null).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBeansOfType(StorageProvider.class)).isEmpty();
        });
    }
    @Test
    void aDedicatedEntryWithoutAReasonFailsStartup() {
        runner(Map.of("storage.layout", "dedicated", "storage.layout.approval-ref", "DEC-FICTIONAL-12"))
                .withPropertyValues("autoreliance.env=ci").run(context -> assertThat(context).hasFailed()
                        .getFailure().rootCause().hasMessageContaining("storage.layout.reason"));
    }
}
