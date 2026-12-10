package com.autoreliance.legacyintegration.storage.conformance;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Assumptions;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * The outcome of each conformance check (task 7.9): PASSED, NOT_APPLICABLE, or BLOCKED, written to
 * {@code target/storage-conformance/<suite>.json}. A not-applicable check is aborted (JUnit reports it skipped, never passed) and
 * recorded as NOT_APPLICABLE with its reason; the suite then asserts the expected outcome of every check, so a wrong capability flag, a
 * check that silently passed where it does not apply, or a check that did not run fails the suite.
 */
public final class ConformanceResults {
    public enum Status {
        PASSED, NOT_APPLICABLE, BLOCKED
    }
    /** The evidence label of a conformance run on a development or CI backend. */
    public static final String CONFORMANCE = "conformance on a development or CI backend; not production evidence";
    /** The evidence label of the SeaweedFS run (task 7.9c, ADR-020): a smoke test, never release evidence. */
    public static final String SMOKE_TEST = "SMOKE TEST: never release evidence; the authoritative prefix-isolation runs are AWS S3 and Ceph RGW "
            + "before production";
    private final String suite;
    private final String evidence;
    private final Map<String, Status> statuses = new TreeMap<>();
    private final Map<String, String> reasons = new TreeMap<>();
    public ConformanceResults(String suite) {
        this(suite, CONFORMANCE);
    }
    public ConformanceResults(String suite, String evidence) {
        this.suite = suite;
        this.evidence = evidence;
    }
    public synchronized void passed(String check) {
        statuses.put(check, Status.PASSED);
    }
    /** Records NOT_APPLICABLE and aborts the running check; it is never reported passed. */
    public void notApplicable(String check, String reason) {
        synchronized (this) {
            statuses.put(check, Status.NOT_APPLICABLE);
            reasons.put(check, reason);
        }
        Assumptions.abort("NOT APPLICABLE: " + reason);
    }
    /** Records BLOCKED (the backend could not be verified, so the check cannot run) and aborts; it is never reported passed. */
    public void blocked(String check, String reason) {
        synchronized (this) {
            statuses.put(check, Status.BLOCKED);
            reasons.put(check, reason);
        }
        Assumptions.abort("BLOCKED: " + reason);
    }
    public synchronized boolean anyBlocked() {
        return statuses.containsValue(Status.BLOCKED);
    }
    public synchronized Map<String, Status> statuses() {
        return Map.copyOf(statuses);
    }
    /** Writes the results file and returns its path. */
    public synchronized Path write(Path directory) {
        ObjectNode root = JsonMapper.builder().build().createObjectNode();
        root.put("suite", suite);
        root.put("evidence", evidence);
        ObjectNode checks = root.putObject("checks");
        statuses.forEach((check, status) -> {
            ObjectNode c = checks.putObject(check);
            c.put("status", status.name());
            if (reasons.containsKey(check)) {
                c.put("reason", reasons.get(check));
            }
        });
        try {
            Files.createDirectories(directory);
            Path file = directory.resolve(suite + ".json");
            Files.writeString(file, root.toPrettyString());
            return file;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
