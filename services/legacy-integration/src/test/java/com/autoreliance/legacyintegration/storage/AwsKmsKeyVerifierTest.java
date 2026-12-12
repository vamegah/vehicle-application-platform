package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
/**
 * Task 7.10: the AWS KMS key check against the local KMS stub ({@link KmsStub}, KMS JSON protocol over the JDK HTTP server). An enabled key
 * whose ARN is the stored value passes; a disabled or pending-deletion key, an unknown key, an alias in place of the ARN, and a key that
 * does not answer within the timeout fail, and no failure message carries the key id. Fictional keys and credentials only.
 */
class AwsKmsKeyVerifierTest {
    KmsStub kms;
    @BeforeEach
    void setUp() throws Exception {
        kms = new KmsStub();
    }
    @AfterEach
    void tearDown() {
        kms.close();
    }
    AwsKmsKeyVerifier verifier(Duration timeout) {
        return new AwsKmsKeyVerifier(kms.settings(timeout),
                StaticCredentialsProvider.create(AwsBasicCredentials.create("FICTIONALACCESSKEY", "FICTIONALSECRETKEY")));
    }
    @Test
    void anEnabledKeyNamedByItsArnPasses() {
        String arn = kms.enabled("11111111-1111-4111-8111-111111111111");
        try (AwsKmsKeyVerifier v = verifier(Duration.ofSeconds(5))) {
            assertThatCode(() -> v.verify(arn)).doesNotThrowAnyException();
        }
        assertThat(kms.requests).containsExactly("TrentService.DescribeKey " + arn);
    }
    @Test
    void aKeyThatIsNotEnabledFails() {
        String[] states = {"Disabled", "PendingDeletion", "PendingImport", "Unavailable"};
        for (int i = 0; i < states.length; i++) {
            String state = states[i];
            String arn = KmsStub.arn("22222222-2222-4222-8222-22222222222" + i);
            kms.keys.put(arn, new String[] {arn, state});
            try (AwsKmsKeyVerifier v = verifier(Duration.ofSeconds(5))) {
                assertThatThrownBy(() -> v.verify(arn)).as(state).hasMessageContaining("not enabled").hasMessageContaining(state)
                        .satisfies(e -> assertThat(e.getMessage()).doesNotContain(arn).doesNotContain("22222222"));
            }
        }
    }
    @Test
    void anUnknownKeyFailsWithoutNamingIt() {
        String arn = KmsStub.arn("33333333-3333-4333-8333-333333333333");
        try (AwsKmsKeyVerifier v = verifier(Duration.ofSeconds(5))) {
            assertThatThrownBy(() -> v.verify(arn)).hasMessageContaining("DescribeKey failed")
                    .satisfies(e -> assertThat(e.getMessage()).doesNotContain("33333333"));
        }
    }
    @Test
    void anAliasInPlaceOfTheArnFails() {
        String arn = KmsStub.arn("44444444-4444-4444-8444-444444444444");
        String alias = "arn:aws:kms:eu-central-1:000000000000:alias/fictional-tenant";
        kms.keys.put(alias, new String[] {arn, "Enabled"});
        try (AwsKmsKeyVerifier v = verifier(Duration.ofSeconds(5))) {
            assertThatThrownBy(() -> v.verify(alias)).hasMessageContaining("not the key's ARN")
                    .satisfies(e -> assertThat(e.getMessage()).doesNotContain("fictional-tenant").doesNotContain("44444444"));
        }
    }
    @Test
    void aKeyThatDoesNotAnswerWithinTheTimeoutFails() {
        String arn = kms.enabled("55555555-5555-4555-8555-555555555555");
        kms.slow.put(arn, Duration.ofSeconds(3));
        long start = System.nanoTime();
        try (AwsKmsKeyVerifier v = verifier(Duration.ofMillis(300))) {
            assertThatThrownBy(() -> v.verify(arn)).hasMessageContaining("DescribeKey failed");
        }
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(3));
    }
}
