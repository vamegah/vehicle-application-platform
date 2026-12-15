package com.autoreliance.legacyintegration.layoutchange;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
/**
 * The pure implementation of the {@link MigrationVerifier} contract (task 7.16): a function over listings and hashes, with no store, no
 * database, and no clock, so it can be tested without a store. It is the only implemented part of the migration in Phase 1. Every key is
 * examined, in key order, and every reason that applies to a key is reported:
 * <ul>
 * <li>an old object that could not be read, or whose new copy could not be read: {@code READ_ERROR};</li>
 * <li>an old object with no new copy: {@code MISSING_NEW}; with a different new hash: {@code OLD_NEW_MISMATCH};</li>
 * <li>an old object with no metadata row: {@code MISSING_METADATA}; with a different recorded hash: {@code METADATA_MISMATCH};</li>
 * <li>a metadata row with no old object: {@code MISSING_OLD};</li>
 * <li>a new object with no old one: {@code EXTRA_NEW}.</li>
 * </ul>
 * An empty old layout with an empty new layout is verified: there is nothing to migrate (decided by the user on 2026-12-15).
 */
public final class HashVerification implements MigrationVerifier {
    @Override
    public Result verify(Map<String, Read> oldObjects, Map<String, Read> newObjects, Map<String, String> metadata) {
        Objects.requireNonNull(oldObjects, "oldObjects");
        Objects.requireNonNull(newObjects, "newObjects");
        Objects.requireNonNull(metadata, "metadata");
        TreeSet<String> keys = new TreeSet<>(oldObjects.keySet());
        keys.addAll(newObjects.keySet());
        keys.addAll(metadata.keySet());
        List<Offence> offences = new ArrayList<>();
        for (String key : keys) {
            Read old = oldObjects.get(key);
            Read copy = newObjects.get(key);
            String recorded = metadata.get(key);
            if (old == null) {
                if (recorded != null) {
                    offences.add(new Offence(key, Reason.MISSING_OLD));
                }
                if (copy != null) {
                    offences.add(new Offence(key, Reason.EXTRA_NEW));
                }
                continue;
            }
            if (old.failed() || (copy != null && copy.failed())) {
                offences.add(new Offence(key, Reason.READ_ERROR));
            }
            if (copy == null) {
                offences.add(new Offence(key, Reason.MISSING_NEW));
            } else if (!old.failed() && !copy.failed() && !old.sha256().equals(copy.sha256())) {
                offences.add(new Offence(key, Reason.OLD_NEW_MISMATCH));
            }
            if (recorded == null) {
                offences.add(new Offence(key, Reason.MISSING_METADATA));
            } else if (!old.failed() && !recorded.equals(old.sha256())) {
                offences.add(new Offence(key, Reason.METADATA_MISMATCH));
            }
        }
        return new Result(offences.isEmpty(), List.copyOf(offences));
    }
}
