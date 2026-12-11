package com.autoreliance.legacyintegration.storage.conformance;
import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.util.List;
import org.junit.jupiter.api.Test;
/**
 * Task 7.9c unit tests (no Docker) of the SeaweedFS digest gate: the smoke test's image reference is the ledger row, digest-pinned, and
 * not configured in compose (it does not run in dev); a pulled digest that differs, a missing repository digest, or a reference without a
 * digest is BLOCKED, never passed.
 */
class DigestGateTest {
    /** The ledger reference, written in full (the pin check accepts the image name only in this form). */
    static final String LEDGER = "chrislusf/seaweedfs:4.55@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9";
    static final String REPOSITORY = LEDGER.substring(0, LEDGER.indexOf(':'));
    static final String DIGEST = LEDGER.substring(LEDGER.indexOf('@') + 1);
    static final String UNPINNED = LEDGER.substring(0, LEDGER.indexOf('@'));
    @Test
    void theSmokeTestImageIsTheLedgerRowAndDoesNotRunInDev() throws Exception {
        String reference = DigestGate.ledgerReference().orElseThrow();
        assertThat(reference).isEqualTo(LEDGER);
        String ledger = Files.readString(DigestGate.REPO.resolve("DEPENDENCIES.lock.md"));
        assertThat(ledger).contains("`" + reference + "`");
        assertThat(Files.readString(DigestGate.REPO.resolve("platform/docker-compose.yml"))).doesNotContain("seaweedfs");
    }
    @Test
    void aMatchingRepositoryDigestPasses() {
        assertThat(DigestGate.verify(LEDGER, List.of(REPOSITORY + "@" + DIGEST))).isNull();
        assertThat(DigestGate.verify(LEDGER, List.of("docker.io/" + REPOSITORY + "@" + DIGEST))).isNull();
        // The containerd image store (GitHub runners) reports the tag too: repo:tag@digest.
        assertThat(DigestGate.verify(LEDGER, List.of(LEDGER))).isNull();
        assertThat(DigestGate.verify(LEDGER, List.of("registry.example:5000/" + REPOSITORY + "@" + DIGEST))).isNull();
        assertThat(DigestGate.verify(LEDGER, List.of(UNPINNED + "@sha256:" + "0".repeat(64)))).as("tagged, wrong digest").isNotNull();
    }
    @Test
    void aDifferentOrMissingDigestIsBlocked() {
        assertThat(DigestGate.verify(LEDGER, List.of(REPOSITORY + "@sha256:" + "0".repeat(64)))).contains("not the ledger digest");
        assertThat(DigestGate.verify(LEDGER, List.of("someone/seaweedfs@" + DIGEST))).as("another repository").isNotNull();
        assertThat(DigestGate.verify(LEDGER, List.of())).contains("no repository digest");
        assertThat(DigestGate.verify(LEDGER, null)).isNotNull();
        assertThat(DigestGate.verify(UNPINNED, List.of(REPOSITORY + "@" + DIGEST))).contains("no digest");
        assertThat(DigestGate.verify(null, List.of())).isNotNull();
    }
}
