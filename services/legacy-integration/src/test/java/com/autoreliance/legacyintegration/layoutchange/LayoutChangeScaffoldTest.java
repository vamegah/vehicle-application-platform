package com.autoreliance.legacyintegration.layoutchange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.storage.BucketRole;
import com.autoreliance.legacyintegration.storage.LayoutResolver;
import com.autoreliance.legacyintegration.storage.TenantLayout;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
/**
 * Task 7.14 unit tests (no Docker) of the Phase 1 layout-change scaffolding: each dual-write operation refuses with
 * {@code NOT_IMPLEMENTED_IN_PHASE_1} and exactly one audit event; every one of the 36 state pairs has its expected outcome (the one no-op,
 * {@code TRANSITION_NOT_ALLOWED} outside the graph, {@code NOT_IMPLEMENTED_IN_PHASE_1} inside it, and the flag flip refused with
 * {@code NO_VERIFIED_MIGRATION} without a recorded verification and {@code NOT_IMPLEMENTED_IN_PHASE_1} with one); a failing audit write
 * still refuses. All tenants are fictional.
 */
class LayoutChangeScaffoldTest {
    static final UUID T = UUID.fromString("5e1f0c2a-7b3d-4e8f-9a6b-1c2d3e4f5a6b");
    static final UUID OTHER = UUID.fromString("7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910");
    static final String FLIP = "transition migration-verified to old-read-only";
    final List<LayoutChangeNotSupportedException> audited = new ArrayList<>();
    final LayoutChangeAudit audit = audited::add;
    static TenantLayout layout(boolean dedicated) {
        return new LayoutResolver("ci", List.of(T), t -> dedicated ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated",
                "storage.layout.reason", "physical-isolation", "storage.layout.approval-ref", "DEC-2026-12-15-fictional",
                "storage.layout.approved-at", "2026-12-15"), 2) : null, Clock.systemUTC()).layout(T);
    }
    void assertRefused(Runnable call, String code, String operation) {
        int before = audited.size();
        assertThatThrownBy(call::run).isInstanceOf(LayoutChangeNotSupportedException.class).satisfies(e -> {
            LayoutChangeNotSupportedException r = (LayoutChangeNotSupportedException) e;
            assertThat(r.code()).isEqualTo(code);
            assertThat(r.tenantId()).isEqualTo(T);
            assertThat(r.operation()).isEqualTo(operation);
            assertThat(r.getMessage()).contains("tenant " + T, operation, code, "ADR-022", "migration path");
        });
        assertThat(audited).as("one audit event").hasSize(before + 1);
        assertThat(audited.get(audited.size() - 1).code()).isEqualTo(code);
    }
    @Test
    void everyDualWriteOperationRefusesWithOneAuditEvent() {
        DualWriteStorage port = new RefusingDualWriteStorage(audit);
        TenantLayout oldLayout = layout(false);
        TenantLayout newLayout = layout(true);
        String key = T + "/raw/documents/" + UUID.randomUUID() + "/" + "ab".repeat(32) + ".pdf";
        Map<String, Runnable> ops = Map.of(
                "dual-write put", () -> port.put(T, BucketRole.RAW, oldLayout, newLayout, key, Path.of("fictional.pdf"), "ab".repeat(32)),
                "dual-write get", () -> port.get(T, BucketRole.RAW, oldLayout, newLayout, key, Path.of("out.pdf"), "ab".repeat(32)),
                "dual-write head", () -> port.head(T, BucketRole.RAW, oldLayout, newLayout, key),
                "dual-write delete", () -> port.delete(T, BucketRole.RAW, oldLayout, newLayout, key));
        for (Map.Entry<String, Runnable> op : ops.entrySet()) {
            assertRefused(op.getValue(), LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1, op.getKey());
        }
        assertThat(audited).hasSize(4);
    }
    @Test
    void everyStatePairHasItsExpectedOutcome() {
        LayoutChangeTransitions transitions = new LayoutChangeTransitions(t -> Optional.empty(), audit);
        List<String> graph = List.of("single-layout>dual-write", "dual-write>migrating", "dual-write>single-layout",
                "migrating>migration-verified", "migrating>dual-write", "migration-verified>old-read-only", "old-read-only>old-decommissioned");
        int pairs = 0;
        for (LayoutChangeState from : LayoutChangeState.values()) {
            for (LayoutChangeState to : LayoutChangeState.values()) {
                pairs++;
                String operation = "transition " + from.value + " to " + to.value;
                if (from == LayoutChangeState.SINGLE_LAYOUT && to == LayoutChangeState.SINGLE_LAYOUT) {
                    int before = audited.size();
                    assertThat(transitions.transition(T, from, to)).isEqualTo(LayoutChangeState.SINGLE_LAYOUT);
                    assertThat(audited).as("the no-op records nothing").hasSize(before);
                } else if (!graph.contains(from.value + ">" + to.value)) {
                    assertRefused(() -> transitions.transition(T, from, to), LayoutChangeNotSupportedException.TRANSITION_NOT_ALLOWED, operation);
                } else if (operation.equals(FLIP)) {
                    assertRefused(() -> transitions.transition(T, from, to), LayoutChangeNotSupportedException.NO_VERIFIED_MIGRATION, operation);
                } else {
                    assertRefused(() -> transitions.transition(T, from, to), LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1, operation);
                }
            }
        }
        assertThat(pairs).isEqualTo(36);
        assertThat(audited).hasSize(35);
        for (LayoutChangeState s : LayoutChangeState.values()) {
            for (LayoutChangeState n : s.next()) {
                assertThat(graph).contains(s.value + ">" + n.value);
            }
        }
        assertThat(List.of(LayoutChangeState.values()).stream().map(s -> s.value).toList()).containsExactly("single-layout", "dual-write",
                "migrating", "migration-verified", "old-read-only", "old-decommissioned");
    }
    @Test
    void theFlagFlipIsRefusedWithoutAndWithARecordedVerification() {
        LayoutChangeTransitions without = new LayoutChangeTransitions(t -> Optional.empty(), audit);
        assertRefused(() -> without.transition(T, LayoutChangeState.MIGRATION_VERIFIED, LayoutChangeState.OLD_READ_ONLY),
                LayoutChangeNotSupportedException.NO_VERIFIED_MIGRATION, FLIP);
        // Another tenant's verification is not this tenant's.
        LayoutChangeTransitions foreign = new LayoutChangeTransitions(t -> Optional.of(new MigrationVerifications.Verification(OTHER,
                Instant.parse("2026-12-15T10:00:00Z"), "FICTIONAL-EVIDENCE")), audit);
        assertRefused(() -> foreign.transition(T, LayoutChangeState.MIGRATION_VERIFIED, LayoutChangeState.OLD_READ_ONLY),
                LayoutChangeNotSupportedException.NO_VERIFIED_MIGRATION, FLIP);
        List<UUID> asked = new ArrayList<>();
        LayoutChangeTransitions with = new LayoutChangeTransitions(t -> {
            asked.add(t);
            return Optional.of(new MigrationVerifications.Verification(t, Instant.parse("2026-12-15T10:00:00Z"), "FICTIONAL-EVIDENCE"));
        }, audit);
        assertRefused(() -> with.transition(T, LayoutChangeState.MIGRATION_VERIFIED, LayoutChangeState.OLD_READ_ONLY),
                LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1, FLIP);
        assertThat(asked).containsExactly(T);
        // Only the flip consults the record.
        assertRefused(() -> with.transition(T, LayoutChangeState.MIGRATING, LayoutChangeState.MIGRATION_VERIFIED),
                LayoutChangeNotSupportedException.NOT_IMPLEMENTED_IN_PHASE_1, "transition migrating to migration-verified");
        assertThat(asked).containsExactly(T);
    }
    @Test
    void aFailingAuditWriteStillRefuses() {
        LayoutChangeAudit broken = r -> {
            throw new IllegalStateException("the outbox is down (fictional)");
        };
        List<Runnable> calls = List.of(
                () -> new RefusingDualWriteStorage(broken).head(T, BucketRole.TEXT, layout(false), layout(true), T + "/text/documents/x/y.txt"),
                () -> new LayoutChangeTransitions(t -> Optional.empty(), broken).transition(T, LayoutChangeState.SINGLE_LAYOUT,
                        LayoutChangeState.DUAL_WRITE));
        for (Runnable call : calls) {
            assertThatThrownBy(call::run).isInstanceOf(LayoutChangeNotSupportedException.class)
                    .satisfies(e -> assertThat(e.getSuppressed()).hasSize(1));
        }
    }
    @Test
    void nullArgumentsAreRejected() {
        LayoutChangeTransitions transitions = new LayoutChangeTransitions(t -> Optional.empty(), audit);
        assertThatThrownBy(() -> transitions.transition(null, LayoutChangeState.SINGLE_LAYOUT, LayoutChangeState.SINGLE_LAYOUT))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> transitions.transition(T, null, LayoutChangeState.DUAL_WRITE)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> transitions.transition(T, LayoutChangeState.DUAL_WRITE, null)).isInstanceOf(NullPointerException.class);
        assertThat(audited).isEmpty();
    }
}
