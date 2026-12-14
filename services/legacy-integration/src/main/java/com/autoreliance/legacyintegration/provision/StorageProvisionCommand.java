package com.autoreliance.legacyintegration.provision;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.autoreliance.legacyintegration.connector.ConnectorRuntimeConfig;
import com.autoreliance.legacyintegration.storage.StorageInitializer;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import com.autoreliance.legacyintegration.storageconfig.JdbcStoredMetadata;
import com.zaxxer.hikari.HikariDataSource;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import java.util.regex.Pattern;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationInfo;
import org.springframework.core.env.Environment;
import org.springframework.core.env.StandardEnvironment;
/**
 * The {@code storage-provision} operator command (task 7.12b), packaged with the {@code legacy-integration} image as a second entry point
 * of the same jar:
 * <pre>
 * java -Dloader.main=com.autoreliance.legacyintegration.provision.StorageProvisionCommand -cp /app/app.jar \
 *     org.springframework.boot.loader.launch.PropertiesLauncher --tenant &lt;tenantId&gt; --operator &lt;principal&gt;
 * </pre>
 * It starts no web server, scheduler, or consumer. Environment: {@code AUTORELIANCE_ENV}, {@code VAULT_ADDR},
 * {@code AUTORELIANCE_VAULT_AUTH_FILE} (the {@code storage-provision} token), {@code AUTORELIANCE_DB_LEGACY_INTEGRATION_URL} and
 * {@code _PASSWORD}. It does not migrate: the schema must be at V10 or later. Exit 0: provisioned, or already provisioned; 2: refused (an
 * invalid argument, an invalid or shared layout entry, an unsupported backend, stored objects); 1: any other failure. It prints one line
 * and never a secret.
 */
public final class StorageProvisionCommand {
    static final int OK = 0;
    static final int FAILED = 1;
    static final int REFUSED = 2;
    private static final Pattern ENV = Pattern.compile("^[a-z0-9]{2,8}$");
    private static final int SCHEMA_VERSION = 10;
    private StorageProvisionCommand() {
    }
    public static void main(String[] args) {
        System.exit(run(args, new StandardEnvironment(), System.out, System.err));
    }
    /** The parsed arguments, or null when they are invalid. */
    record Arguments(UUID tenant, String operator) {
    }
    static Arguments parse(String[] args) {
        UUID tenant = null;
        String operator = null;
        for (int i = 0; i < args.length; i++) {
            String value = i + 1 < args.length ? args[i + 1] : null;
            switch (args[i]) {
                case "--tenant" -> {
                    if (value == null || tenant != null) {
                        return null;
                    }
                    try {
                        tenant = UUID.fromString(value);
                    } catch (IllegalArgumentException e) {
                        return null;
                    }
                    if (!tenant.toString().equals(value)) {
                        return null; // the lowercase canonical form only
                    }
                    i++;
                }
                case "--operator" -> {
                    if (value == null || operator != null || value.isBlank() || value.length() > 256
                            || value.chars().anyMatch(c -> c < 0x20 || c == 0x7f)) {
                        return null;
                    }
                    operator = value;
                    i++;
                }
                default -> {
                    return null;
                }
            }
        }
        return tenant == null || operator == null ? null : new Arguments(tenant, operator);
    }
    static int run(String[] args, Environment env, PrintStream out, PrintStream err) {
        Arguments a = parse(args);
        if (a == null) {
            err.println("storage-provision: refused (INVALID_ARGUMENTS): usage: --tenant <lowercase tenant UUID> --operator <principal>");
            return REFUSED;
        }
        String name = env.getProperty("AUTORELIANCE_ENV");
        if (name == null || !ENV.matcher(name).matches()) {
            err.println("storage-provision: failed: AUTORELIANCE_ENV is 2 to 8 lowercase letters or digits");
            return FAILED;
        }
        try (HikariDataSource ds = new LegacyIntegrationPersistence().legacyIntegrationDataSource(env)) {
            ds.setMaximumPoolSize(2);
            requireSchema(ds);
            VaultProvisionSecrets secrets = new VaultProvisionSecrets(ConnectorRuntimeConfig.vault(env));
            StorageSettings settings = secrets.settings();
            if (settings == null) {
                throw new IllegalStateException("no object-store settings are stored");
            }
            Clock clock = Clock.systemUTC();
            StorageProvision provision = new StorageProvision(name, secrets, admin -> StorageProvision.garage(admin, Duration.ofSeconds(10)),
                    new JdbcStoredMetadata(ds), (tenant, credential) -> StorageInitializer.hasSharedObject(name, settings, tenant, credential),
                    new JdbcProvisionRecords(ds, clock), clock);
            return report(provision.run(a.tenant(), a.operator()), out, err);
        } catch (Exception e) {
            err.println("storage-provision: failed: " + (e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage()));
            return FAILED;
        }
    }
    static int report(StorageProvision.Result result, PrintStream out, PrintStream err) {
        if (result.outcome() == StorageProvision.Outcome.REFUSED) {
            err.println("storage-provision: refused (" + result.code() + "): " + result.message());
            return REFUSED;
        }
        out.println("storage-provision: " + result.outcome().name().toLowerCase() + ": " + result.message());
        return OK;
    }
    private static void requireSchema(HikariDataSource ds) {
        Flyway flyway = new LegacyIntegrationPersistence().legacyIntegrationFlyway(ds);
        MigrationInfo current = flyway.info().current();
        if (current == null || current.getVersion() == null || Integer.parseInt(current.getVersion().getVersion()) < SCHEMA_VERSION) {
            throw new IllegalStateException("the legacy_integration schema is not at V" + SCHEMA_VERSION + " (start legacy-integration first)");
        }
    }
}
