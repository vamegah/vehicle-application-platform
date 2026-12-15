package com.autoreliance.legacyintegration.layoutchange;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
/**
 * The recorded migration verifications that the flag-flip guard reads (task 7.14). A verification is the result of the verified background
 * migration of phase (b) (task 7.16: every object copied, the old, the new, and the metadata SHA-256 equal, and no extra object in the new
 * layout). Phase 1 has no stored implementation and no table: nothing records a verification yet.
 */
@FunctionalInterface
public interface MigrationVerifications {
    /** A verified migration of one tenant: when it was verified and the reference of its evidence. */
    record Verification(UUID tenantId, Instant verifiedAt, String evidenceRef) {
    }
    Optional<Verification> find(UUID tenantId);
}
