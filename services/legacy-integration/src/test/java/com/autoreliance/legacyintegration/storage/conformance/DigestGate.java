package com.autoreliance.legacyintegration.storage.conformance;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.testcontainers.DockerClientFactory;
/**
 * The digest gate of the SeaweedFS smoke test (task 7.9c): the image reference is the one row of DEPENDENCIES.lock.md, and the run is
 * BLOCKED, never passed, when that reference has no digest, the image cannot be pulled, or the pulled image's repository digest is not
 * the ledger's.
 */
public final class DigestGate {
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    /** A backticked {@code <owner>/seaweedfs:<tag>@sha256:<digest>} reference (the pin check accepts the image name only as the full ledger reference). */
    private static final Pattern LEDGER_REF = Pattern.compile("`([a-z0-9._-]+/seaweedfs:[^`@\\s]+@sha256:[0-9a-f]{64})`");
    private DigestGate() {
    }
    /** The SeaweedFS image reference of the ledger row, or empty when the row is missing or has no digest. */
    public static Optional<String> ledgerReference() throws Exception {
        Matcher m = LEDGER_REF.matcher(Files.readString(REPO.resolve("DEPENDENCIES.lock.md")));
        return m.find() ? Optional.of(m.group(1)) : Optional.empty();
    }
    /**
     * Null when one of the pulled image's repository digests is the ledger reference's digest; otherwise the reason the run is BLOCKED.
     * {@code reference} is {@code repo:tag@sha256:...}; a repository digest is {@code [registry/]repo@sha256:...}.
     */
    public static String verify(String reference, List<String> repoDigests) {
        int at = reference == null ? -1 : reference.indexOf("@sha256:");
        if (at < 0) {
            return "the ledger reference has no digest";
        }
        String repository = reference.substring(0, reference.lastIndexOf(':', at));
        String digest = reference.substring(at + 1);
        if (repoDigests == null || repoDigests.isEmpty()) {
            return "the pulled image has no repository digest";
        }
        for (String d : repoDigests) {
            String name = d.substring(0, Math.max(0, d.indexOf('@')));
            // Newer Docker engines (the containerd image store) report repo:tag@digest; drop a tag after the last '/', never a registry port.
            int slash = name.lastIndexOf('/');
            int colon = name.lastIndexOf(':');
            if (colon > slash) {
                name = name.substring(0, colon);
            }
            if (d.endsWith("@" + digest) && (name.equals(repository) || name.endsWith("/" + repository))) {
                return null;
            }
        }
        return "the pulled digest " + repoDigests + " is not the ledger digest " + digest;
    }
    /** Pulls the image (when missing) and returns its repository digests; throws when it cannot be pulled. */
    public static List<String> pullAndInspect(String reference) throws InterruptedException {
        var docker = DockerClientFactory.instance().client();
        docker.pullImageCmd(reference).start().awaitCompletion();
        return docker.inspectImageCmd(reference).exec().getRepoDigests();
    }
}
