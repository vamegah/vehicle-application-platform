package com.autoreliance.configurationassurance.rules;

import java.util.ArrayList;
import java.util.List;

/**
 * The Config_Rule_Engine (task 10.2, Req 7.1 to 7.5, 7.7): evaluates a snapshot against the enabled rules of a rule set, in rule ID order.
 * The overall status is {@code fail} when any rule failed, otherwise {@code not-evaluable} when any rule was not evaluable, otherwise
 * {@code pass} (the contract's ConfigValidationCompleted rule). Pure: it reads only its input, so the same snapshot, facts, and rule set
 * always give the same result. It never touches the Dependency_Graph store; graph facts come in through {@link RuleInput}.
 */
public final class RuleEngine {

    /** One rule's outcome within an evaluation. */
    public record RuleEvaluation(Rule rule, Rule.Outcome outcome) {
    }

    public record Evaluation(String ruleSetVersion, String overallStatus, List<RuleEvaluation> results) {
        public List<String> failedRuleIds() {
            return results.stream().filter(r -> r.outcome().status().equals(Rule.FAIL)).map(r -> r.rule().id()).toList();
        }
    }

    private RuleEngine() {
    }

    public static Evaluation evaluate(RuleInput input, RuleSet ruleSet) {
        List<RuleEvaluation> results = new ArrayList<>();
        for (Rule rule : ruleSet.enabledRules()) {
            results.add(new RuleEvaluation(rule, rule.evaluate(input)));
        }
        String overall = results.stream().anyMatch(r -> r.outcome().status().equals(Rule.FAIL)) ? Rule.FAIL
                : results.stream().anyMatch(r -> r.outcome().status().equals(Rule.NOT_EVALUABLE)) ? Rule.NOT_EVALUABLE : Rule.PASS;
        return new Evaluation(ruleSet.version(), overall, List.copyOf(results));
    }
}
