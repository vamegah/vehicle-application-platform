package com.autoreliance.legacyintegration.layoutchange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.legacyintegration.layoutchange.MigrationVerifier.Offence;
import com.autoreliance.legacyintegration.layoutchange.MigrationVerifier.Read;
import com.autoreliance.legacyintegration.layoutchange.MigrationVerifier.Reason;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
/**
 * Task 7.16: examples of the migration verification contract ({@link HashVerification}), with no store. Verified only for a complete set
 * with three equal hashes per object and no extra new object; otherwise unverified, with every offending key and its reason. All keys and
 * hashes are fictional.
 */
class HashVerificationTest {
    static final String T = "5e1f0c2a-7b3d-4e8f-9a6b-1c2d3e4f5a6b";
    static final String K1 = T + "/raw/documents/d1/" + "a".repeat(64) + ".pdf";
    static final String K2 = T + "/text/documents/d1/" + "b".repeat(64) + ".txt";
    static final String H1 = "1".repeat(64);
    static final String H2 = "2".repeat(64);
    static final String H3 = "3".repeat(64);
    final MigrationVerifier verifier = new HashVerification();
    Map<String, Read> objects(Object... keyHash) {
        Map<String, Read> m = new HashMap<>();
        for (int i = 0; i < keyHash.length; i += 2) {
            m.put((String) keyHash[i], keyHash[i + 1] instanceof Read r ? r : Read.hash((String) keyHash[i + 1]));
        }
        return m;
    }
    Map<String, String> rows(String... keyHash) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < keyHash.length; i += 2) {
            m.put(keyHash[i], keyHash[i + 1]);
        }
        return m;
    }
    void unverified(MigrationVerifier.Result r, Offence... offences) {
        assertThat(r.verified()).isFalse();
        assertThat(r.offences()).containsExactly(offences);
    }
    @Test
    void allEqualIsVerified() {
        MigrationVerifier.Result r = verifier.verify(objects(K1, H1, K2, H2), objects(K1, H1, K2, H2), rows(K1, H1, K2, H2));
        assertThat(r.verified()).isTrue();
        assertThat(r.offences()).isEmpty();
    }
    @Test
    void anOldNewMismatchIsUnverified() {
        unverified(verifier.verify(objects(K1, H1, K2, H2), objects(K1, H3, K2, H2), rows(K1, H1, K2, H2)), new Offence(K1, Reason.OLD_NEW_MISMATCH));
    }
    @Test
    void aMetadataMismatchIsUnverified() {
        unverified(verifier.verify(objects(K1, H1, K2, H2), objects(K1, H1, K2, H2), rows(K1, H1, K2, H3)), new Offence(K2, Reason.METADATA_MISMATCH));
    }
    @Test
    void aMissingNewObjectIsUnverified() {
        unverified(verifier.verify(objects(K1, H1, K2, H2), objects(K1, H1), rows(K1, H1, K2, H2)), new Offence(K2, Reason.MISSING_NEW));
    }
    @Test
    void anExtraObjectInTheNewLayoutIsUnverified() {
        unverified(verifier.verify(objects(K1, H1), objects(K1, H1, K2, H2), rows(K1, H1)), new Offence(K2, Reason.EXTRA_NEW));
    }
    @Test
    void anEmptyOldLayoutIsVerifiedOnlyWhenTheNewOneIsEmptyToo() {
        assertThat(verifier.verify(Map.of(), Map.of(), Map.of()).verified()).isTrue();
        unverified(verifier.verify(Map.of(), objects(K1, H1), Map.of()), new Offence(K1, Reason.EXTRA_NEW));
    }
    @Test
    void aMissingMetadataRowAndARowWithNoOldObjectAreUnverified() {
        unverified(verifier.verify(objects(K1, H1), objects(K1, H1), Map.of()), new Offence(K1, Reason.MISSING_METADATA));
        unverified(verifier.verify(objects(K1, H1), objects(K1, H1), rows(K1, H1, K2, H2)), new Offence(K2, Reason.MISSING_OLD));
    }
    @Test
    void aReadErrorOnEitherSideIsUnverifiedAndHidesNoOtherOffence() {
        unverified(verifier.verify(objects(K1, Read.failed("timeout (fictional)")), objects(K1, H1), rows(K1, H1)), new Offence(K1, Reason.READ_ERROR));
        unverified(verifier.verify(objects(K1, H1), objects(K1, Read.failed("403 (fictional)")), rows(K1, H2)), new Offence(K1, Reason.READ_ERROR),
                new Offence(K1, Reason.METADATA_MISMATCH));
    }
    @Test
    void everyOffendingKeyIsListedInKeyOrder() {
        MigrationVerifier.Result r = verifier.verify(objects(K2, H2, K1, H1), objects(K1, H3, "z/extra", H1), rows(K1, H1, K2, H2));
        assertThat(r.offences()).containsExactly(new Offence(K1, Reason.OLD_NEW_MISMATCH), new Offence(K2, Reason.MISSING_NEW),
                new Offence("z/extra", Reason.EXTRA_NEW));
        assertThat(r.offences()).isEqualTo(List.copyOf(r.offences()));
    }
    @Test
    void nullInputsAreRejected() {
        assertThatThrownBy(() -> verifier.verify(null, Map.of(), Map.of())).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> Read.hash(null)).isInstanceOf(NullPointerException.class);
    }
}
