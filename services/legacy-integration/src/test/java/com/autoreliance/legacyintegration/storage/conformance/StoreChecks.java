package com.autoreliance.legacyintegration.storage.conformance;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.S3Exception;
/**
 * The store-level checks of the conformance suite (task 7.9), run with a raw SDK client that bypasses the adapter, so they test what the
 * object store itself enforces. Each returns the violations it found (empty when the store enforces the rule), so the negative fixtures can
 * assert that an over-broad grant is detected.
 */
public final class StoreChecks {
    private StoreChecks() {
    }
    /** A raw client with the production settings shape and the when-required checksum settings. */
    public static S3Client raw(StorageSettings settings, StorageCredentials credentials) {
        var builder = S3Client.builder().region(Region.of(settings.region()))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(credentials.accessKeyId(), credentials.secretAccessKey())))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(settings.pathStyle()).build())
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .httpClientBuilder(Apache5HttpClient.builder());
        if (settings.endpoint() != null) {
            builder.endpointOverride(settings.endpoint());
        }
        return builder.build();
    }
    /** The status the store answered, or 200 when the call succeeded. */
    static int status(Supplier<?> call) {
        try {
            call.get();
            return 200;
        } catch (S3Exception e) {
            return e.statusCode();
        }
    }
    /**
     * The data-readiness credential gets 403 on GetObject and on ListBucket of the raw bucket and 403 on a write to the text bucket.
     * {@code rawKey} is an existing raw object; {@code textKey} a key under a tenant's text prefix.
     */
    public static List<String> rawBucketDenial(S3Client dataReadiness, String rawBucket, String rawKey, String textBucket, String textKey) {
        List<String> violations = new ArrayList<>();
        int get = status(() -> dataReadiness.getObjectAsBytes(b -> b.bucket(rawBucket).key(rawKey)));
        if (get != 403) {
            violations.add("GetObject on the raw bucket answered " + get + ", not 403");
        }
        int list = status(() -> dataReadiness.listObjectsV2(b -> b.bucket(rawBucket)));
        if (list != 403) {
            violations.add("ListBucket on the raw bucket answered " + list + ", not 403");
        }
        int put = status(() -> dataReadiness.putObject(b -> b.bucket(textBucket).key(textKey), RequestBody.fromString("FICTIONAL write probe")));
        if (put != 403) {
            violations.add("PutObject on the text bucket answered " + put + ", not 403");
        }
        int delete = status(() -> dataReadiness.deleteObject(b -> b.bucket(textBucket).key(textKey)));
        if (delete != 403) {
            violations.add("DeleteObject on the text bucket answered " + delete + ", not 403");
        }
        return violations;
    }
    /** A read of tenant A's object with tenant B's credential answers 403 or 404. */
    public static List<String> crossTenantRead(S3Client otherTenant, String bucket, String key) {
        int get = status(() -> otherTenant.getObjectAsBytes(b -> b.bucket(bucket).key(key)));
        return Set.of(403, 404).contains(get) ? List.of() : List.of("GetObject of another tenant's object answered " + get + ", not 403 or 404");
    }
}
