package com.autoreliance.legacyintegration.connector.ci;
import com.autoreliance.legacyintegration.acl.CiTestResultMapper;
import com.autoreliance.legacyintegration.connector.Connector;
import com.autoreliance.legacyintegration.connector.ConnectorCredential;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * The Azure DevOps connector (task 7.3c, Req 3.8): the test results of a tenant's completed builds, read with the Azure DevOps REST API
 * 7.1 and delivered as {@code ci.azure-devops.test-result} records for the ACL. Per batch: the completed builds after the checkpoint (the last
 * build ID), oldest first ({@code /_apis/build/builds}), their test runs ({@code /_apis/test/runs?buildUri=...}), and each run's results
 * ({@code /_apis/test/Runs/{id}/results}). The build's queue-time variables name the software artifact under test (settings
 * {@code ecu-variable}, {@code firmware-variable}, {@code calibration-variable}; default AR_ECU, AR_FIRMWARE_VERSION, AR_CALIBRATION_ID); a
 * build without them yields records the ACL rejects. Credential (Vault, kv/tenants/{tenantId}/connectors/azure-devops): {@code baseUrl} (the
 * organization and project URL) and {@code token} (a personal access token). Other settings: {@code environment} (ci), {@code batch-size}
 * (builds per batch, 20), {@code allow-http} (tests only).
 */
public final class AzureDevOpsConnector implements Connector {
    public static final String NAME = "azure-devops";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private Map<String, String> settings = Map.of();
    @Override
    public String kind() {
        return "azure-devops";
    }
    @Override
    public String name() {
        return NAME;
    }
    @Override
    public boolean sourceProvidesVersions() {
        return false;
    }
    @Override
    public void configure(Map<String, String> settings) {
        this.settings = Map.copyOf(settings);
    }
    private String setting(String key, String fallback) {
        return settings.getOrDefault(key, fallback);
    }
    private CiHttp http(ConnectorCredential credential) {
        return new CiHttp(credential.get("baseUrl"), "", credential.get("token"), Boolean.parseBoolean(setting("allow-http", "false")));
    }
    @Override
    public void testConnection(ConnectorCredential credential) throws ConnectionFailure {
        http(credential).get("/_apis/build/builds?$top=1&api-version=7.1");
    }
    @Override
    public Batch extract(String tenantId, ConnectorCredential credential, String checkpoint) throws ConnectionFailure {
        CiHttp http = http(credential);
        long after = checkpoint == null ? 0 : Long.parseLong(checkpoint);
        int batchSize = Integer.parseInt(setting("batch-size", "20"));
        List<JsonNode> builds = new ArrayList<>();
        for (JsonNode build : http.get("/_apis/build/builds?statusFilter=completed&queryOrder=finishTimeAscending&api-version=7.1").path("value")) {
            if (build.path("id").asLong() > after) {
                builds.add(build);
            }
        }
        builds.sort((a, b) -> Long.compare(a.path("id").asLong(), b.path("id").asLong()));
        List<LegacyRecord> records = new ArrayList<>();
        long last = after;
        for (JsonNode build : builds.subList(0, Math.min(batchSize, builds.size()))) {
            long buildId = build.path("id").asLong();
            Map<String, String> variables = variables(build.path("parameters").asString(""));
            for (JsonNode run : http.get("/_apis/test/runs?buildUri=vstfs:///Build/Build/" + buildId + "&api-version=7.1").path("value")) {
                long runId = run.path("id").asLong();
                for (JsonNode result : http.get("/_apis/test/Runs/" + runId + "/results?api-version=7.1").path("value")) {
                    Map<String, Object> c = new HashMap<>();
                    c.put("RUN_ID", Long.toString(runId));
                    c.put("CASE_ID", text(result, "automatedTestName", text(result, "testCaseTitle", null)));
                    c.put("OUTCOME", text(result, "outcome", null));
                    c.put("STARTED", text(result, "startedDate", null));
                    c.put("FINISHED", text(result, "completedDate", null));
                    c.put("DURATION_MS", result.has("durationInMs") ? Long.toString((long) result.path("durationInMs").asDouble()) : null);
                    c.put("COMMIT", text(build, "sourceVersion", null));
                    c.put("BUILD_ID", text(build, "buildNumber", null));
                    c.put("ENVIRONMENT", setting("environment", "ci"));
                    c.put("ECU", variables.get(setting("ecu-variable", "AR_ECU")));
                    c.put("FW", variables.get(setting("firmware-variable", "AR_FIRMWARE_VERSION")));
                    c.put("CAL", variables.get(setting("calibration-variable", "AR_CALIBRATION_ID")));
                    records.add(LegacyRecord.of("azure-devops", CiTestResultMapper.AZURE_DEVOPS, c));
                }
            }
            last = buildId;
        }
        return new Batch(records, Long.toString(last), builds.size() <= batchSize);
    }
    /** The queue-time variables: Azure DevOps returns them as a JSON object in a string. */
    private static Map<String, String> variables(String parameters) {
        Map<String, String> out = new HashMap<>();
        if (parameters.isBlank()) {
            return out;
        }
        try {
            JSON.readTree(parameters).properties().forEach(e -> out.put(e.getKey(), e.getValue().asString()));
        } catch (RuntimeException e) {
            // not a JSON object: no variables, the ACL rejects the results
        }
        return out;
    }
    private static String text(JsonNode node, String field, String fallback) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? fallback : value.asString();
    }
}
