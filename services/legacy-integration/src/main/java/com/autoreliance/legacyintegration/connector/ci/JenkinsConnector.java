package com.autoreliance.legacyintegration.connector.ci;
import com.autoreliance.legacyintegration.acl.CiTestResultMapper;
import com.autoreliance.legacyintegration.connector.Connector;
import com.autoreliance.legacyintegration.connector.ConnectorCredential;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
/**
 * The Jenkins connector (task 7.3c, Req 3.8): the test results of a tenant's completed builds of one job, read with the Jenkins JSON API and
 * delivered as {@code ci.jenkins.test-result} records for the ACL. Per batch: the job's completed builds after the checkpoint (the last build
 * number), oldest first ({@code /job/{job}/api/json}), and each build's test report ({@code /job/{job}/{number}/testReport/api/json}; a build
 * without one has no results). The build parameters name the software artifact under test (settings {@code ecu-variable},
 * {@code firmware-variable}, {@code calibration-variable}; default AR_ECU, AR_FIRMWARE_VERSION, AR_CALIBRATION_ID). Credential (Vault,
 * kv/tenants/{tenantId}/connectors/jenkins): {@code baseUrl}, {@code user}, and {@code token} (an API token). Settings: {@code job} (required),
 * {@code environment} (ci), {@code batch-size} (builds per batch, 20), {@code allow-http} (tests only).
 */
public final class JenkinsConnector implements Connector {
    public static final String NAME = "jenkins";
    private Map<String, String> settings = Map.of();
    @Override
    public String kind() {
        return "jenkins";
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
        String job = settings.get("job");
        if (job == null || job.isBlank()) {
            throw new IllegalArgumentException("the Jenkins connector needs its job setting");
        }
        this.settings = Map.copyOf(settings);
    }
    private String setting(String key, String fallback) {
        return settings.getOrDefault(key, fallback);
    }
    private String jobPath() {
        return "/job/" + URLEncoder.encode(setting("job", ""), StandardCharsets.UTF_8).replace("+", "%20");
    }
    private CiHttp http(ConnectorCredential credential) {
        return new CiHttp(credential.get("baseUrl"), credential.get("user"), credential.get("token"), Boolean.parseBoolean(setting("allow-http", "false")));
    }
    @Override
    public void testConnection(ConnectorCredential credential) throws ConnectionFailure {
        http(credential).get(jobPath() + "/api/json?tree=name");
    }
    @Override
    public Batch extract(String tenantId, ConnectorCredential credential, String checkpoint) throws ConnectionFailure {
        CiHttp http = http(credential);
        long after = checkpoint == null ? 0 : Long.parseLong(checkpoint);
        int batchSize = Integer.parseInt(setting("batch-size", "20"));
        List<JsonNode> builds = new ArrayList<>();
        for (JsonNode build : http.get(jobPath() + "/api/json?tree=builds[number,result,timestamp,duration,actions[parameters[name,value]]]").path("builds")) {
            if (build.path("number").asLong() > after && !build.path("result").isNull() && build.has("result")) {
                builds.add(build);
            }
        }
        builds.sort((a, b) -> Long.compare(a.path("number").asLong(), b.path("number").asLong()));
        List<LegacyRecord> records = new ArrayList<>();
        long last = after;
        String job = setting("job", "");
        for (JsonNode build : builds.subList(0, Math.min(batchSize, builds.size()))) {
            long number = build.path("number").asLong();
            Map<String, String> parameters = parameters(build);
            long started = build.path("timestamp").asLong();
            long finished = started + build.path("duration").asLong();
            JsonNode report;
            try {
                report = http.get(jobPath() + "/" + number + "/testReport/api/json");
            } catch (ConnectionFailure noReport) {
                if (noReport.getMessage().endsWith("404")) {
                    last = number;
                    continue; // a build without a test report has no results
                }
                throw noReport;
            }
            for (JsonNode suite : report.path("suites")) {
                for (JsonNode testCase : suite.path("cases")) {
                    Map<String, Object> c = new HashMap<>();
                    c.put("RUN_ID", job + "#" + number);
                    c.put("CASE_ID", testCase.path("className").asString("") + "." + testCase.path("name").asString(""));
                    c.put("OUTCOME", testCase.path("status").asString(null));
                    c.put("STARTED", Long.toString(started));
                    c.put("FINISHED", Long.toString(finished));
                    c.put("DURATION_MS", Long.toString(Math.round(testCase.path("duration").asDouble() * 1000)));
                    c.put("BUILD_ID", Long.toString(number));
                    c.put("COMMIT", parameters.get("GIT_COMMIT"));
                    c.put("ENVIRONMENT", setting("environment", "ci"));
                    c.put("ECU", parameters.get(setting("ecu-variable", "AR_ECU")));
                    c.put("FW", parameters.get(setting("firmware-variable", "AR_FIRMWARE_VERSION")));
                    c.put("CAL", parameters.get(setting("calibration-variable", "AR_CALIBRATION_ID")));
                    records.add(LegacyRecord.of("jenkins", CiTestResultMapper.JENKINS, c));
                }
            }
            last = number;
        }
        return new Batch(records, Long.toString(last), builds.size() <= batchSize);
    }
    private static Map<String, String> parameters(JsonNode build) {
        Map<String, String> out = new HashMap<>();
        for (JsonNode action : build.path("actions")) {
            for (JsonNode p : action.path("parameters")) {
                if (p.hasNonNull("name") && p.hasNonNull("value")) {
                    out.put(p.get("name").asString(), p.get("value").asString());
                }
            }
        }
        return out;
    }
}
