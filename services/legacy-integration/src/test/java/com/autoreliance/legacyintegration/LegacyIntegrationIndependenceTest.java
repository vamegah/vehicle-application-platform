package com.autoreliance.legacyintegration;
import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
/**
 * Task 7.2b repository tests (no database, no Docker): legacy-integration reaches data-readiness only through Kafka (ADR-008, ADR-024).
 * No file of the service holds a data-readiness URL, host and port, base-URL setting, route, or generated client; the only exception
 * allowed by the design is the registered /admin/* cache-read client of task 7.15, which does not exist yet, so there is none. An HTTP
 * client exists only in the CI connector package, which calls the tenant's own CI system (task 7.3c). And no Pact
 * pair between the two contexts exists in contracts/pact-pairs.yaml. (The class name avoids "Pact": the pact-pairs CI check counts
 * *Pact*Test.java files of this service as provider tests.)
 */
class LegacyIntegrationIndependenceTest {
    static final Path SERVICE = Path.of("").toAbsolutePath();
    static final Path REPO = SERVICE.getParent().getParent();
    static final List<Pattern> FORBIDDEN = List.of(
            Pattern.compile("(?i)data[-_]readiness[-_a-z]*\\s*[:/]\\s*\\d"),
            Pattern.compile("(?i)https?://[^\\s'\"]*data[-_]readiness"),
            Pattern.compile("(?i)DATA_?READINESS_?(URL|URI|HOST|BASE|ENDPOINT|ADDR|PORT)"),
            Pattern.compile("(?i)data[-_]?readiness[-_]?(client|api|sdk|stub)"),
            Pattern.compile("DataReadiness(Client|Api|Stub)"),
            Pattern.compile("(?i)/api/v1/data-readiness"));
    static List<Path> files() throws Exception {
        try (Stream<Path> all = Files.walk(SERVICE)) {
            return all.filter(Files::isRegularFile).filter(p -> !p.toString().contains("target") && !p.equals(SERVICE.resolve(
                    "src/test/java/com/autoreliance/legacyintegration/LegacyIntegrationIndependenceTest.java")))
                    .filter(p -> p.toString().matches(".*\\.(java|yml|yaml|properties|xml|sql|json|md)$")).toList();
        }
    }
    @Test
    void noFileOfTheServiceHoldsADataReadinessUrlHostSettingRouteOrClient() throws Exception {
        List<String> offenders = new ArrayList<>();
        for (Path f : files()) {
            List<String> lines = Files.readAllLines(f);
            for (int i = 0; i < lines.size(); i++) {
                for (Pattern p : FORBIDDEN) {
                    if (p.matcher(lines.get(i)).find()) {
                        offenders.add(SERVICE.relativize(f) + ":" + (i + 1) + ": " + lines.get(i).strip());
                    }
                }
            }
        }
        assertThat(offenders).isEmpty();
        assertThat(files()).isNotEmpty();
    }
    @Test
    void anHttpClientExistsOnlyInTheCiConnectorPackage() throws Exception {
        // Task 7.3c: the Azure DevOps and Jenkins connectors call the tenant's own CI system with the JDK HttpClient (connector/ci/CiHttp).
        // Task 7.7: the S3-compatible StorageProvider adapter (storage/) calls the object store through the AWS SDK and its pinned
        // apache5 HTTP client. No other class of the service may hold an HTTP client or the AWS SDK: there is no HTTP call to another
        // context on a data path (ADR-024).
        // Task 7.12b: the operator command storage-provision (provision/) calls the object store's admin API (Garage admin API v2,
        // JDK HttpClient). It runs only as its own process, is never part of the service, and calls no other context.
        Path ci = SERVICE.resolve("src/main/java/com/autoreliance/legacyintegration/connector/ci");
        Path storage = SERVICE.resolve("src/main/java/com/autoreliance/legacyintegration/storage");
        Path provision = SERVICE.resolve("src/main/java/com/autoreliance/legacyintegration/provision");
        List<String> offenders = new ArrayList<>();
        for (Path f : files()) {
            if (!f.toString().endsWith(".java") || !f.startsWith(SERVICE.resolve("src/main")) || f.startsWith(ci) || f.startsWith(storage) || f.startsWith(provision)) {
                continue;
            }
            String text = Files.readString(f);
            for (String client : List.of("java.net.http.HttpClient", "org.springframework.web.client.RestClient", "org.springframework.web.client.RestTemplate",
                    "org.springframework.web.reactive.function.client.WebClient", "okhttp3", "org.apache.hc.client5",
                    "software.amazon.awssdk")) {
                if (text.contains(client)) {
                    offenders.add(SERVICE.relativize(f) + ": " + client);
                }
            }
        }
        assertThat(offenders).isEmpty();
    }
    @Test
    void theOpenApiContractHasNoTextExtractionOperation() throws Exception {
        // Task 7.5c: PDF text reaches data-readiness only through document.text.extracted (ADR-008); the HTTP contract offers document
        // metadata reads and nothing that extracts, parses, or returns text.
        String openapi = Files.readString(REPO.resolve("contracts/openapi/legacy-integration.yaml"));
        List<String> paths = new ArrayList<>();
        List<String> operations = new ArrayList<>();
        for (String line : openapi.split("\\R")) {
            if (line.matches("^  /\\S+:\\s*$")) {
                paths.add(line.strip());
            }
            if (line.strip().startsWith("operationId:")) {
                operations.add(line.strip());
            }
        }
        assertThat(paths).isNotEmpty();
        assertThat(paths).noneMatch(p -> p.matches("(?i).*(extract|text|parse|ocr).*"));
        assertThat(operations).isNotEmpty().noneMatch(o -> o.matches("(?i).*(extract|text|parse|ocr).*"));
        String documents = openapi.substring(openapi.indexOf("  /api/v1/legacy-integration/documents:"));
        documents = documents.substring(0, documents.indexOf("  /api/v1/legacy-integration/health:"));
        assertThat(documents).doesNotContainPattern("(?m)^    (post|put|patch|delete):");
    }
    @Test
    void noPactPairBetweenLegacyIntegrationAndDataReadinessExists() throws Exception {
        String pairs = Files.readString(REPO.resolve("contracts/pact-pairs.yaml"));
        for (String line : pairs.split("\\R")) {
            if (line.strip().startsWith("- name:")) {
                String name = line.toLowerCase();
                assertThat(name.contains("legacy-integration") && name.contains("data-readiness")).as(line).isFalse();
            }
        }
        try (Stream<Path> tests = Files.walk(SERVICE.resolve("src/test"))) {
            assertThat(tests.filter(p -> p.getFileName().toString().matches(".*Pact.*Test\\.java")).toList()).isEmpty();
        }
    }
}
