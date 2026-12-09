package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@code test.result.recorded} (task 7.3c, Req 3.8): one test result of a CI system, as the Azure DevOps or Jenkins connector delivers it.
 * Columns (set by the connector from the CI API): RUN_ID, CASE_ID, OUTCOME, STARTED, FINISHED, DURATION_MS, COMMIT, BUILD_ID, ENVIRONMENT, and
 * the three build variables that name the software artifact under test, ECU, FW, CAL. The CI system's own formats are translated here:
 * <ul>
 * <li>kind {@code ci.azure-devops.test-result}: OUTCOME Passed, Failed, NotExecuted, Error, Aborted, Timeout, Inconclusive; STARTED and
 * FINISHED RFC 3339 with fractions.</li>
 * <li>kind {@code ci.jenkins.test-result}: OUTCOME PASSED, FIXED, FAILED, REGRESSION, SKIPPED; STARTED and FINISHED epoch milliseconds.</li>
 * </ul>
 * The payload holds every contract field except testResultId, occurrenceVersion, softwareArtifactCanonicalId, and coveredEntityCanonicalIds,
 * which the TestResultPublisher sets from the identity projection; the triple travels in {@link AclMapper.Mapped#references()}.
 */
public final class CiTestResultMapper implements AclMapper {
    public static final String TOPIC = "test.result.recorded";
    public static final String AZURE_DEVOPS = "ci.azure-devops.test-result";
    public static final String JENKINS = "ci.jenkins.test-result";
    static final Map<String, String> AZURE_OUTCOMES = Map.of("PASSED", "passed", "FAILED", "failed", "NOTEXECUTED", "skipped", "ERROR", "error",
            "ABORTED", "error", "TIMEOUT", "error", "INCONCLUSIVE", "error");
    static final Map<String, String> JENKINS_OUTCOMES = Map.of("PASSED", "passed", "FIXED", "passed", "FAILED", "failed", "REGRESSION", "failed",
            "SKIPPED", "skipped");
    static final Set<String> ENVIRONMENTS = Set.of("ci", "sil", "hil");
    private static final DateTimeFormatter RFC3339 = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    @Override
    public String topic() {
        return TOPIC;
    }
    @Override
    public Set<String> kinds() {
        return Set.of(AZURE_DEVOPS, JENKINS);
    }
    @Override
    public Mapped map(LegacyRecord record) throws RecordRejected {
        boolean azure = record.kind().equals(AZURE_DEVOPS);
        if (!azure && !record.kind().equals(JENKINS)) {
            throw new RecordRejected("unknown-kind");
        }
        Columns c = Columns.of(record);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("testCaseId", c.required("CASE_ID"));
        payload.put("testRunId", c.required("RUN_ID"));
        payload.put("result", c.code("OUTCOME", azure ? AZURE_OUTCOMES : JENKINS_OUTCOMES));
        payload.put("ciSystem", azure ? "azure-devops" : "jenkins");
        String environment = c.required("ENVIRONMENT").toLowerCase();
        if (!ENVIRONMENTS.contains(environment)) {
            throw new RecordRejected("unmapped-code:environment");
        }
        payload.put("environment", environment);
        String started = c.optional("STARTED");
        if (started != null) {
            payload.put("startedAt", instant(started, azure, "started"));
        }
        payload.put("finishedAt", instant(c.required("FINISHED"), azure, "finished"));
        String duration = c.optional("DURATION_MS");
        if (duration != null) {
            payload.put("durationMs", c.requiredInteger("DURATION_MS", 0));
        }
        ErpMasterdataMapper.putIfPresent(payload, "commitId", c.optional("COMMIT"));
        ErpMasterdataMapper.putIfPresent(payload, "firmwareBuildId", c.optional("BUILD_ID"));
        Map<String, String> references = Map.of("ecu", c.required("ECU"), "firmwareVersion", c.required("FW"), "calibrationId", c.required("CAL"));
        return new Mapped(TOPIC, payload, List.of(), references);
    }
    private static String instant(String value, boolean rfc3339, String column) throws RecordRejected {
        try {
            Instant at = rfc3339 ? OffsetDateTime.parse(value).toInstant() : Instant.ofEpochMilli(Long.parseLong(value));
            return RFC3339.format(at);
        } catch (DateTimeParseException | NumberFormatException e) {
            throw new RecordRejected("malformed-column:" + column);
        }
    }
}
