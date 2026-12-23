package com.autoreliance.configurationassurance.rules;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Task 10.2 unit tests of REGION-001: a released region passes, another region fails, missing supportedRegions is not evaluable. */
class RegionalConfigurationRuleTest {

    final Rule rule = new RegionalConfigurationRule();

    @Test
    void anArtifactReleasedForTheRegionPasses() {
        FactsFixture f = new FactsFixture("FIC-EU");
        f.artifact(Map.of("supportedRegions", "FIC-US, FIC-EU"));
        assertThat(rule.evaluate(f.input()).status()).isEqualTo(Rule.PASS);
    }

    @Test
    void anArtifactNotReleasedForTheRegionFails() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID fw = f.artifact(Map.of("supportedRegions", "FIC-US"));
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.FAIL);
        assertThat(o.offending()).containsExactly(fw);
    }

    @Test
    void missingSupportedRegionsOrAnUnknownArtifactIsNotEvaluable() {
        FactsFixture f = new FactsFixture("FIC-EU");
        UUID fw = f.artifact(Map.of());
        Rule.Outcome o = rule.evaluate(f.input());
        assertThat(o.status()).isEqualTo(Rule.NOT_EVALUABLE);
        assertThat(o.missing()).containsExactly("software-artifact:" + fw + ".supportedRegions");
        FactsFixture g = new FactsFixture("FIC-EU");
        g.artifact(Map.of("supportedRegions", "FIC-EU"));
        assertThat(rule.evaluate(g.inputWithUnknownArtifact()).status()).as("an artifact missing from the facts").isEqualTo(Rule.NOT_EVALUABLE);
    }
}
