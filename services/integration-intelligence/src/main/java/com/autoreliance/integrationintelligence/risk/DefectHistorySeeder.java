package com.autoreliance.integrationintelligence.risk;

import com.autoreliance.integrationintelligence.graph.DependencyGraph;
import com.autoreliance.integrationintelligence.identity.IdentityGraphProjection;
import com.autoreliance.tenancy.TenantJdbc;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loads the FICTIONAL defect history of local development (task 9.9, decided by the user on 2026-12-23) from a CSV file at startup. It
 * exists only when {@value RiskConsumerConfig#SEED_FILE} names a file, which only compose sets (platform/fixtures/defect-history, mounted
 * read-only), so no other environment gets seed rows and no migration inserts them.
 *
 * <p>Format: a header {@code tenant_id,entity_type,name,defect_count,source_ref}, then one row per entity; blank lines and lines starting
 * with {@code #} are ignored. {@code entity_type} is {@code ecu} or {@code calibration-file}, and {@code name} the ECU or calibration ID as
 * in the identity events, so the row's Canonical_ID is the one the Dependency_Graph derives for that name. Only rows of the configured
 * tenants are loaded, each tenant in its own tenant-bound transaction; a row of another tenant is skipped. Loading is idempotent (upsert).
 * A malformed file fails the start, naming the line.
 */
public final class DefectHistorySeeder {

    private static final Logger LOG = LoggerFactory.getLogger(DefectHistorySeeder.class);
    static final String HEADER = "tenant_id,entity_type,name,defect_count,source_ref";
    static final Map<String, String> LABELS = Map.of("ecu", DependencyGraph.ECU, "calibration-file", DependencyGraph.CALIBRATION_FILE);
    private static final Pattern UUID_FORM = Pattern.compile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");

    record Row(UUID tenant, String entityType, String name, int defects, String sourceRef) {
        UUID canonicalId() {
            return IdentityGraphProjection.derivedId(tenant, LABELS.get(entityType), name);
        }
    }

    private final TenantJdbc tx;
    private final Path file;
    private final Set<UUID> tenants;

    public DefectHistorySeeder(DataSource dataSource, Path file, Set<UUID> tenants) {
        this.tx = new TenantJdbc(dataSource);
        this.file = file;
        this.tenants = tenants;
    }

    /** Reads the file and upserts every row of a configured tenant; returns the number of rows loaded. */
    public int seed() throws IOException, SQLException {
        Map<UUID, List<Row>> byTenant = new LinkedHashMap<>();
        int skipped = 0;
        for (Row row : parse(Files.readAllLines(file, StandardCharsets.UTF_8))) {
            if (tenants.contains(row.tenant())) {
                byTenant.computeIfAbsent(row.tenant(), t -> new ArrayList<>()).add(row);
            } else {
                skipped++;
            }
        }
        int loaded = 0;
        for (Map.Entry<UUID, List<Row>> e : byTenant.entrySet()) {
            loaded += tx.inTenantTransaction(e.getKey(), c -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + RiskScores.SCHEMA + ".defect_history (tenant_id, canonical_id, "
                        + "entity_type, defect_count, source_ref) VALUES (?, ?, ?, ?, ?) ON CONFLICT (tenant_id, canonical_id) DO UPDATE SET "
                        + "entity_type = EXCLUDED.entity_type, defect_count = EXCLUDED.defect_count, source_ref = EXCLUDED.source_ref, updated_at = now()")) {
                    for (Row row : e.getValue()) {
                        ps.setObject(1, row.tenant());
                        ps.setObject(2, row.canonicalId());
                        ps.setString(3, row.entityType());
                        ps.setInt(4, row.defects());
                        ps.setString(5, row.sourceRef());
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
                return e.getValue().size();
            });
        }
        LOG.info("loaded {} FICTIONAL defect history rows from {} ({} rows of other tenants skipped)", loaded, file.getFileName(), skipped);
        return loaded;
    }

    static List<Row> parse(List<String> lines) {
        List<Row> rows = new ArrayList<>();
        boolean header = false;
        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i).strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            if (!header) {
                if (!line.equals(HEADER)) {
                    throw new IllegalArgumentException("defect history line " + (i + 1) + ": the header must be " + HEADER);
                }
                header = true;
                continue;
            }
            String[] f = line.split(",", -1);
            if (f.length != 5 || !UUID_FORM.matcher(f[0]).matches() || !LABELS.containsKey(f[1]) || f[2].isBlank() || f[2].length() > 64
                    || !f[3].matches("^[0-9]{1,6}$") || f[4].isBlank() || f[4].length() > 128) {
                throw new IllegalArgumentException("defect history line " + (i + 1) + " is not tenant_id,ecu|calibration-file,name,defects,source_ref");
            }
            rows.add(new Row(UUID.fromString(f[0]), f[1], f[2], Integer.parseInt(f[3]), f[4]));
        }
        return rows;
    }
}
