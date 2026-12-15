package com.autoreliance.legacyintegration.layoutchange;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import com.zaxxer.hikari.HikariDataSource;
import java.io.PrintStream;
import java.time.Clock;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.UnaryOperator;
/**
 * The operator-driven {@code layout-migrate} job, phase (b) of the three-phase layout change (task 7.16; design "Tenant storage onboarding
 * and layout change", ADR-022), packaged with the {@code legacy-integration} image as an entry point of the same jar:
 * <pre>
 * java -Dloader.main=com.autoreliance.legacyintegration.layoutchange.LayoutMigrateCommand -cp /app/app.jar \
 *     org.springframework.boot.loader.launch.PropertiesLauncher --tenant &lt;tenantId&gt; --operator &lt;principal&gt;
 * </pre>
 * Phase 1 skeleton that fails closed: it refuses to run. It records one {@code storage.layout-change-refused} audit event
 * ({@code NOT_IMPLEMENTED_IN_PHASE_1}, operation {@code layout-migrate}) through the context's outbox, prints that the migration copy is
 * not implemented in Phase 1, and exits 2. It builds no object-store client, reads no Vault value, copies nothing, and deletes nothing. It
 * has no scheduler trigger and no compose service. The verification contract it will apply is {@link MigrationVerifier}. Environment:
 * {@code AUTORELIANCE_DB_LEGACY_INTEGRATION_URL} and {@code _PASSWORD} (the outbox of the audit event). Exit 2: refused (also invalid
 * arguments); 1: the refusal could not be audited. Like every class of the package it uses no Spring type.
 */
public final class LayoutMigrateCommand {
    static final int FAILED = 1;
    static final int REFUSED = 2;
    public static final String MESSAGE = "the migration copy is not implemented in Phase 1; nothing was copied";
    private LayoutMigrateCommand() {
    }
    public static void main(String[] args) {
        System.exit(run(args, System::getenv, System.out, System.err));
    }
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
                        return null;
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
    static int run(String[] args, UnaryOperator<String> env, PrintStream out, PrintStream err) {
        return run(args, env, out, err, e -> {
            String url = e.apply("AUTORELIANCE_DB_LEGACY_INTEGRATION_URL");
            String password = e.apply("AUTORELIANCE_DB_LEGACY_INTEGRATION_PASSWORD");
            if (url == null || password == null) {
                throw new IllegalStateException("AUTORELIANCE_DB_LEGACY_INTEGRATION_URL and _PASSWORD are required");
            }
            HikariDataSource ds = new HikariDataSource();
            ds.setPoolName("layout-migrate");
            ds.setJdbcUrl(url);
            ds.setUsername(LegacyIntegrationPersistence.SCHEMA);
            ds.setPassword(password);
            ds.setSchema(LegacyIntegrationPersistence.SCHEMA);
            ds.setMaximumPoolSize(1);
            return ds;
        });
    }
    static int run(String[] args, UnaryOperator<String> env, PrintStream out, PrintStream err,
            Function<UnaryOperator<String>, HikariDataSource> dataSources) {
        Arguments a = parse(args);
        if (a == null) {
            err.println("layout-migrate: refused (INVALID_ARGUMENTS): usage: --tenant <lowercase tenant UUID> --operator <principal>");
            return REFUSED;
        }
        LayoutChangeNotSupportedException refusal = new LayoutChangeNotSupportedException(a.tenant(),
                LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1, "layout-migrate");
        try (HikariDataSource ds = dataSources.apply(env)) {
            new OutboxLayoutChangeAudit(ds, Clock.systemUTC()).refused(refusal);
        } catch (RuntimeException e) {
            err.println("layout-migrate: failed: the refusal of tenant " + a.tenant() + " could not be audited");
            return FAILED;
        }
        err.println("layout-migrate: refused (" + refusal.code() + "): tenant " + a.tenant() + ": " + MESSAGE + "; " + LayoutChangeNotSupportedException.RESOLUTION);
        return REFUSED;
    }
}
