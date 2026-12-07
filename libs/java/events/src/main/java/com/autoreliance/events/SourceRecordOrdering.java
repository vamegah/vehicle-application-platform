package com.autoreliance.events;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Ordering of versions of one source record (design "Source key strategy", ADR-016). For an incoming event e and the
 * stored state s of (tenantId, topic, naturalKey): (1) equal contentHash changes nothing in the canonical layer: when e's
 * position (rules 2 and 3) is later the stored position advances to it ({@code ADVANCE}), otherwise {@code NO_OP}, so the stored
 * state stays the maximum of every delivered event in any delivery order (ADR-016 amendment of 2026-12-05); (2) when both carry
 * sourceRecordVersion and they differ, the higher version wins; (3) otherwise the later extractedAt wins, compared as
 * instants; (4) otherwise the larger contentHash wins, compared as lowercase hex strings. Mixed presence reports
 * {@code source_version_mixed}; equal versions with different content report {@code source_version_conflict}.
 */
public final class SourceRecordOrdering {

    public static final String MIXED = "source_version_mixed";
    public static final String CONFLICT = "source_version_conflict";

    public enum Outcome { APPLY, ADVANCE, IGNORE, NO_OP }

    /** Stored or incoming state; {@code sourceRecordVersion} is null when the source provides none. */
    public record SourceRecordState(Long sourceRecordVersion, String extractedAt, String contentHash) {
    }

    public record Decision(Outcome outcome, List<String> metrics) {
    }

    private SourceRecordOrdering() {
    }

    public static Decision compare(SourceRecordState incoming, SourceRecordState stored) {
        if (stored == null) {
            return new Decision(Outcome.APPLY, List.of());
        }
        if (incoming.contentHash().equals(stored.contentHash())) {
            return sameContent(incoming, stored);
        }
        List<String> metrics = new ArrayList<>();
        Long a = incoming.sourceRecordVersion();
        Long b = stored.sourceRecordVersion();
        if (a != null && b != null) {
            if (!a.equals(b)) {
                return new Decision(a > b ? Outcome.APPLY : Outcome.IGNORE, List.of());
            }
            metrics.add(CONFLICT);
        } else if ((a == null) != (b == null)) {
            metrics.add(MIXED);
        }
        int byTime = OffsetDateTime.parse(incoming.extractedAt()).toInstant().compareTo(OffsetDateTime.parse(stored.extractedAt()).toInstant());
        if (byTime != 0) {
            return new Decision(byTime > 0 ? Outcome.APPLY : Outcome.IGNORE, List.copyOf(metrics));
        }
        return new Decision(incoming.contentHash().compareTo(stored.contentHash()) > 0 ? Outcome.APPLY : Outcome.IGNORE,
                List.copyOf(metrics));
    }
    /** Rule 1: the same content again; a later position advances the stored one. Equal versions with equal content are no conflict. */
    private static Decision sameContent(SourceRecordState incoming, SourceRecordState stored) {
        Long a = incoming.sourceRecordVersion();
        Long b = stored.sourceRecordVersion();
        if (a != null && b != null && !a.equals(b)) {
            return new Decision(a > b ? Outcome.ADVANCE : Outcome.NO_OP, List.of());
        }
        boolean later = OffsetDateTime.parse(incoming.extractedAt()).toInstant().isAfter(OffsetDateTime.parse(stored.extractedAt()).toInstant());
        if (!later) {
            return new Decision(Outcome.NO_OP, List.of());
        }
        return new Decision(Outcome.ADVANCE, (a == null) != (b == null) ? List.of(MIXED) : List.of());
    }
}
