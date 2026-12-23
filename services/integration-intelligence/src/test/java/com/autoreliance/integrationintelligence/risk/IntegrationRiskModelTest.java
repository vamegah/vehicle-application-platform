package com.autoreliance.integrationintelligence.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Affected;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Factor;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Input;
import com.autoreliance.integrationintelligence.risk.IntegrationRiskModel.Score;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Task 9.9 unit tests of the scoring model (no container): score and confidence bounds, every factor with its weight and supporting IDs,
 * the changed artifact always cited, an unavailable factor lowering confidence and not inventing a contribution, the model version, and
 * determinism. All data is fictional.
 */
class IntegrationRiskModelTest {

    static final List<String> TYPES = List.of("ecu", "firmware-version", "calibration-file", "sensor", "cloud-service", "configuration-snapshot");

    static List<Affected> affected(int n, Random r) {
        List<Affected> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            out.add(new Affected(new UUID(r.nextLong(), r.nextLong()), TYPES.get(r.nextInt(TYPES.size())), 1 + r.nextInt(4)));
        }
        return out;
    }

    static Factor factor(Score s, String name) {
        return s.factors().stream().filter(f -> f.name().equals(name)).findFirst().orElseThrow();
    }

    @Test
    void scoresAndConfidenceStayInTheirBounds() {
        Random r = new Random(1);
        for (int i = 0; i < 500; i++) {
            List<Affected> a = affected(r.nextInt(400), r);
            Map<UUID, Integer> defects = new java.util.HashMap<>();
            a.forEach(x -> defects.put(x.canonicalId(), r.nextInt(1000)));
            for (Optional<Map<UUID, Integer>> d : List.of(Optional.<Map<UUID, Integer>>empty(), Optional.of(defects))) {
                Score s = IntegrationRiskModel.score(new Input(UUID.randomUUID(), a, d));
                assertThat(s.score()).isBetween(0.0, 100.0);
                assertThat(s.confidence()).isBetween(0.0, 1.0);
                assertThat(s.factors()).allSatisfy(f -> {
                    assertThat(f.weight()).isPositive();
                    if (f.available()) {
                        assertThat(f.contribution()).isBetween(0.0, 100.0);
                    } else {
                        assertThat(f.contribution()).isNull();
                    }
                });
            }
        }
        Score none = IntegrationRiskModel.score(new Input(UUID.randomUUID(), List.of(), Optional.of(Map.of())));
        assertThat(none.score()).isZero();
        assertThat(none.confidence()).isEqualTo(1.0);
    }

    @Test
    void everyFactorCarriesItsWeightAndSupportAndTheArtifactIsAlwaysCited() {
        UUID artifact = UUID.randomUUID();
        UUID ecu = UUID.randomUUID();
        UUID cal = UUID.randomUUID();
        Score s = IntegrationRiskModel.score(new Input(artifact, List.of(new Affected(ecu, "ecu", 1), new Affected(cal, "calibration-file", 1)),
                Optional.of(Map.of(ecu, 3))));
        assertThat(s.factors()).extracting(Factor::name).containsExactly(IntegrationRiskModel.AFFECTED_NODE_COUNT,
                IntegrationRiskModel.CRITICAL_ENTITY_EXPOSURE, IntegrationRiskModel.HISTORICAL_DEFECT_CORRELATION);
        assertThat(s.factors()).extracting(Factor::weight).containsExactly(0.5, 0.3, 0.2);
        assertThat(factor(s, IntegrationRiskModel.AFFECTED_NODE_COUNT).supportingIds()).containsExactlyInAnyOrder(ecu.toString(), cal.toString());
        assertThat(factor(s, IntegrationRiskModel.CRITICAL_ENTITY_EXPOSURE).supportingIds()).containsExactly(ecu.toString());
        assertThat(factor(s, IntegrationRiskModel.HISTORICAL_DEFECT_CORRELATION).supportingIds()).containsExactly(ecu.toString());
        assertThat(s.citations()).first().satisfies(c -> {
            assertThat(c.type()).isEqualTo("graph-entity");
            assertThat(c.id()).isEqualTo(artifact.toString());
        });
        assertThat(s.citations()).extracting(IntegrationRiskModel.Citation::type).containsOnly("graph-entity");
        assertThat(s.modelVersion()).isEqualTo(IntegrationRiskModel.MODEL_VERSION);

        Score empty = IntegrationRiskModel.score(new Input(artifact, List.of(), Optional.empty()));
        assertThat(empty.citations()).as("no impact still cites the changed artifact").hasSize(1);
    }

    @Test
    void anUnavailableFactorLowersConfidenceNotTheOtherContributions() {
        Random r = new Random(7);
        List<Affected> a = affected(30, r);
        Score with = IntegrationRiskModel.score(new Input(UUID.randomUUID(), a, Optional.of(Map.of())));
        Score without = IntegrationRiskModel.score(new Input(UUID.randomUUID(), a, Optional.empty()));
        assertThat(with.confidence()).isEqualTo(1.0);
        assertThat(without.confidence()).isEqualTo(0.8);
        Factor missing = factor(without, IntegrationRiskModel.HISTORICAL_DEFECT_CORRELATION);
        assertThat(missing.available()).isFalse();
        assertThat(missing.contribution()).isNull();
        assertThat(missing.supportingIds()).isEmpty();
        assertThat(without.score()).as("an empty history and a missing one score alike: nothing is estimated for the gap").isEqualTo(with.score());
        assertThat(factor(without, IntegrationRiskModel.AFFECTED_NODE_COUNT).contribution())
                .isEqualTo(factor(with, IntegrationRiskModel.AFFECTED_NODE_COUNT).contribution());
    }

    @Test
    void aSupersetOfAffectedEntitiesNeverScoresLower() {
        Random r = new Random(11);
        for (int i = 0; i < 500; i++) {
            List<Affected> small = affected(r.nextInt(60), r);
            List<Affected> large = new ArrayList<>(small);
            large.addAll(affected(r.nextInt(60), r));
            Map<UUID, Integer> defects = new java.util.HashMap<>();
            large.forEach(x -> {
                if (r.nextBoolean()) {
                    defects.put(x.canonicalId(), r.nextInt(20));
                }
            });
            UUID artifact = UUID.randomUUID();
            for (Optional<Map<UUID, Integer>> d : List.of(Optional.<Map<UUID, Integer>>empty(), Optional.of(defects))) {
                assertThat(IntegrationRiskModel.score(new Input(artifact, large, d)).score())
                        .isGreaterThanOrEqualTo(IntegrationRiskModel.score(new Input(artifact, small, d)).score());
            }
        }
    }

    @Test
    void theSameInputScoresTheSameAndCitationsAreBounded() {
        Random r = new Random(3);
        List<Affected> a = affected(500, r);
        Input in = new Input(UUID.randomUUID(), a, Optional.of(Map.of(a.get(0).canonicalId(), 2)));
        assertThat(IntegrationRiskModel.score(in)).isEqualTo(IntegrationRiskModel.score(in));
        Score s = IntegrationRiskModel.score(in);
        assertThat(s.citations()).hasSizeLessThanOrEqualTo(IntegrationRiskModel.MAX_CITATIONS);
        assertThat(s.factors()).allSatisfy(f -> assertThat(f.supportingIds()).hasSizeLessThanOrEqualTo(IntegrationRiskModel.MAX_SUPPORTING));
        assertThat(s.citations()).doesNotHaveDuplicates();
    }
}
