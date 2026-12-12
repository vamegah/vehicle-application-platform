package com.autoreliance.legacyintegration.storage;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.KmsClientBuilder;
import software.amazon.awssdk.services.kms.model.KeyState;
import software.amazon.awssdk.services.kms.model.KeyMetadata;
/**
 * The AWS KMS key check of the encryption guard (task 7.10): one {@code DescribeKey} per key, bounded by the configured timeout, and the key
 * must be {@code Enabled} and the stored value must be its ARN. Credentials come from the given provider (in production the platform's default AWS credential chain, the workload
 * identity of the pod). A failure never carries the key id into its message.
 */
public final class AwsKmsKeyVerifier implements KmsKeyVerifier, AutoCloseable {
    private final KmsClient client;
    public AwsKmsKeyVerifier(EncryptionSettings settings, AwsCredentialsProvider credentials) {
        KmsClientBuilder builder = KmsClient.builder().credentialsProvider(credentials).httpClientBuilder(Apache5HttpClient.builder())
                .overrideConfiguration(o -> o.apiCallTimeout(settings.kmsTimeout()).apiCallAttemptTimeout(settings.kmsTimeout()));
        if (settings.kmsRegion() != null) {
            builder.region(Region.of(settings.kmsRegion()));
        }
        if (settings.kmsEndpoint() != null) {
            builder.endpointOverride(settings.kmsEndpoint());
        }
        this.client = builder.build();
    }
    /** With the default AWS credential chain. */
    public static AwsKmsKeyVerifier withDefaultCredentials(EncryptionSettings settings) {
        return new AwsKmsKeyVerifier(settings, DefaultCredentialsProvider.builder().build());
    }
    @Override
    public void verify(String keyId) {
        KeyMetadata metadata;
        try {
            metadata = client.describeKey(r -> r.keyId(keyId)).keyMetadata();
        } catch (RuntimeException e) {
            throw new IllegalStateException("DescribeKey failed (" + e.getClass().getSimpleName() + ")");
        }
        if (metadata == null || metadata.keyState() != KeyState.ENABLED) {
            throw new IllegalStateException("the key is not enabled (" + (metadata == null ? "no metadata" : metadata.keyStateAsString()) + ")");
        }
        // The put response names the key by its ARN, and the adapter compares it with the stored value, so the stored value is the key ARN
        // (not an alias or a bare key id).
        if (!keyId.equals(metadata.arn())) {
            throw new IllegalStateException("the stored keyArn is not the key's ARN (an alias or a bare key id is not accepted)");
        }
    }
    @Override
    public void close() {
        client.close();
    }
}
