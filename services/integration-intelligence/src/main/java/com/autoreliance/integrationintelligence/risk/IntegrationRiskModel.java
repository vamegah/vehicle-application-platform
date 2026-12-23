package com.autoreliance.integrationintelligence.risk;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * The Risk_Predictor's scoring model (task 9.9, Req 6.1 to 6.5, 18.1; decided by the user on 2026-12-23). A rule-based estimate in Phase 1:
 * three factors, each with a fixed weight and a contribution from 0 to 100; the weights sum to 1, so the score is from 0 to 100.
 * <ul>
 * <li>{@value #AFFECTED_NODE_COUNT} (weight 0.5): {@code 100 n / (n + 20)} for {@code n} affected entities; always available.</li>
 * <li>{@value #CRITICAL_ENTITY_EXPOSURE} (weight 0.3): {@code 100 e / (e + 30)}, where {@code e} sums a fixed weight per affected entity's
 * type (ECU and configuration snapshot 3, firmware version and cloud service 2, calibration file and sensor 1); always available. The
 * criticality comes from the entity type, because the graph carries no criticality tag.</li>
 * <li>{@value #HISTORICAL_DEFECT_CORRELATION} (weight 0.2): {@code 100 d / (d + 10)}, where {@code d} sums the recorded defects of the
 * changed artifact and the affected entities in the tenant's defect history; unavailable when the tenant has no defect history.</li>
 * </ul>
 * Monotonicity (Req 6.3): every contribution is a non-decreasing function of a non-negative integer sum over the affected set, so a superset
 * of affected entities, all else equal, scores higher or equal; rounding to two decimals keeps that order. An unavailable factor gets no
 * contribution and lowers the confidence (the sum of the available factors' weights) instead of being estimated (Req 6.4).
 *
 * <p>Citations (Req 18.1, 18.4): the changed artifact first, then the entities that support each factor, as graph entities. Each factor
 * lists at most {@value #MAX_SUPPORTING} supporting IDs and the result at most {@value #MAX_CITATIONS} citations, nearest entities first.
 */
public final class IntegrationRiskModel {

    public static final String MODEL_VERSION = "ii-risk-rules-1.0.0";
    public static final String AFFECTED_NODE_COUNT = "affected-node-count";
    public static final String CRITICAL_ENTITY_EXPOSURE = "critical-entity-exposure";
    public static final String HISTORICAL_DEFECT_CORRELATION = "historical-defect-correlation";
    static final double W_COUNT = 0.5;
    static final double W_EXPOSURE = 0.3;
    static final double W_DEFECTS = 0.2;
    static final int MAX_SUPPORTING = 50;
    static final int MAX_CITATIONS = 100;
    static final Map<String, Integer> TYPE_WEIGHTS = Map.of("ecu", 3, "configuration-snapshot", 3, "firmware-version", 2, "cloud-service", 2,
            "calibration-file", 1, "sensor", 1);
    static final Set<String> CRITICAL_TYPES = Set.of("ecu", "configuration-snapshot");

    /** One affected entity of the impact result. */
    public record Affected(UUID canonicalId, String entityType, int depth) {
    }

    /**
     * The model's input. {@code defects} is empty when the tenant has no defect history (the factor is unavailable), otherwise the recorded
     * defects of the entities that have any (an entity absent from the map has none).
     */
    public record Input(UUID artifact, List<Affected> affected, Optional<Map<UUID, Integer>> defects) {
    }

    /** One factor: its contribution is null when it is unavailable. */
    public record Factor(String name, double weight, Double contribution, boolean available, List<String> supportingIds) {
    }

    public record Citation(String type, String id) {
    }

    public record Score(double score, double confidence, List<Factor> factors, List<Citation> citations, String modelVersion) {
    }

    private IntegrationRiskModel() {
    }

    public static Score score(Input in) {
        List<Affected> nearest = in.affected().stream()
                .sorted(Comparator.comparingInt(Affected::depth).thenComparing(a -> a.canonicalId().toString())).toList();

        int n = nearest.size();
        Factor count = new Factor(AFFECTED_NODE_COUNT, W_COUNT, saturate(n, 20), true, ids(nearest.stream().map(Affected::canonicalId).toList()));

        int exposure = 0;
        List<UUID> critical = new ArrayList<>();
        for (Affected a : nearest) {
            exposure += TYPE_WEIGHTS.getOrDefault(a.entityType(), 0);
            if (CRITICAL_TYPES.contains(a.entityType())) {
                critical.add(a.canonicalId());
            }
        }
        Factor criticalExposure = new Factor(CRITICAL_ENTITY_EXPOSURE, W_EXPOSURE, saturate(exposure, 30), true, ids(critical));

        Factor defects;
        if (in.defects().isEmpty()) {
            defects = new Factor(HISTORICAL_DEFECT_CORRELATION, W_DEFECTS, null, false, List.of());
        } else {
            Map<UUID, Integer> history = in.defects().get();
            int d = 0;
            List<UUID> withDefects = new ArrayList<>();
            List<UUID> considered = new ArrayList<>();
            considered.add(in.artifact());
            nearest.forEach(a -> considered.add(a.canonicalId()));
            for (UUID id : considered) {
                int k = Math.max(0, history.getOrDefault(id, 0));
                if (k > 0) {
                    d += k;
                    withDefects.add(id);
                }
            }
            defects = new Factor(HISTORICAL_DEFECT_CORRELATION, W_DEFECTS, saturate(d, 10), true, ids(withDefects));
        }

        List<Factor> factors = List.of(count, criticalExposure, defects);
        double raw = 0;
        double confidence = 0;
        for (Factor f : factors) {
            if (f.available()) {
                raw += f.weight() * f.contribution();
                confidence += f.weight();
            }
        }
        Set<String> cited = new LinkedHashSet<>();
        cited.add(in.artifact().toString());
        factors.forEach(f -> cited.addAll(f.supportingIds()));
        List<Citation> citations = cited.stream().limit(MAX_CITATIONS).map(id -> new Citation("graph-entity", id)).toList();
        return new Score(round(Math.min(100, Math.max(0, raw)), 2), round(Math.min(1, confidence), 3), factors, citations, MODEL_VERSION);
    }

    /** {@code 100 x / (x + k)}: 0 at 0, rising, below 100. */
    static double saturate(int x, int k) {
        return round(100.0 * x / (x + (double) k), 2);
    }

    static double round(double v, int places) {
        return BigDecimal.valueOf(v).setScale(places, RoundingMode.HALF_UP).doubleValue();
    }

    private static List<String> ids(List<UUID> ids) {
        return ids.stream().limit(MAX_SUPPORTING).map(UUID::toString).toList();
    }
}
