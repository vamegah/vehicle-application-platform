package com.autoreliance.legacyintegration.storage;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
/**
 * The S3-compatible StorageProvider adapter (task 7.7, ADR-012, ADR-013, ADR-018), the only implementation in every profile and under both
 * layouts: the layout changes the resolved bucket name, never a code path. It runs AWS SDK for Java v2 with path-style addressing as
 * configured, the configured region, and when-required request checksums and response validation (Garage rejects the SDK default
 * checksums). The SHA-256 is verified on put (the file is hashed and must match the declared value; Content-MD5 lets the store reject a
 * corrupted upload; the SHA-256 is stored as {@code x-amz-meta-sha256}) and on get (the download is hashed and must match the stored
 * metadata and the expected value). ETags are not compared: under SSE-KMS they are not the MD5 of the object. It deletes with single-object
 * DeleteObject only and sends no ACL, policy, versioning, or tagging call. Every operation is checked against the tenant's cached layout
 * before the credential is resolved or a request is sent, and the adapter logs nothing. Every constructor takes the process id of the
 * layout cache registry and refuses to build for a process that is not on it (task 7.17). Under SSE-KMS (task 7.10) every put sends
 * {@code x-amz-server-side-encryption: aws:kms} with the tenant's key id, resolved before any request; the response must confirm
 * {@code aws:kms} and that key, otherwise the object is deleted and the put fails.
 */
public final class S3StorageProvider implements StorageProvider, AutoCloseable {
    /** The user-metadata name of the stored SHA-256 ({@code x-amz-meta-sha256}). */
    public static final String SHA256_METADATA = "sha256";
    private static final Pattern SHA256 = Pattern.compile("^[0-9a-f]{64}$");
    private final S3Client client;
    private final LayoutResolver layouts;
    private final StorageCredentials.Source credentials;
    private final TenantKeys keys;
    private final String processId;
    /** The ListObjectsV2 page size; null leaves the store's default (1000). Tests set a small value to exercise pagination. */
    Integer listPageSize;
    public S3StorageProvider(String processId, StorageSettings settings, LayoutResolver layouts, StorageCredentials.Source credentials) {
        this(processId, settings, layouts, credentials, TenantKeys.NONE, List.of());
    }
    /** As the three-argument constructor, with the tenant SSE-KMS keys resolved by the encryption guard (task 7.10). */
    public S3StorageProvider(String processId, StorageSettings settings, LayoutResolver layouts, StorageCredentials.Source credentials,
            TenantKeys keys) {
        this(processId, settings, layouts, credentials, keys, List.of());
    }
    /** As the public constructors, with execution interceptors for tests that record or inspect the requests sent. */
    S3StorageProvider(String processId, StorageSettings settings, LayoutResolver layouts, StorageCredentials.Source credentials,
            List<ExecutionInterceptor> interceptors) {
        this(processId, settings, layouts, credentials, TenantKeys.NONE, interceptors);
    }
    S3StorageProvider(String processId, StorageSettings settings, LayoutResolver layouts, StorageCredentials.Source credentials, TenantKeys keys,
            List<ExecutionInterceptor> interceptors) {
        // Task 7.17: no process caches the layout unless the aggregate read-back can read its cache.
        LayoutCacheRegistry.requireRegistered(processId);
        this.processId = processId;
        this.keys = Objects.requireNonNull(keys);
        this.client = client(settings, interceptors);
        this.layouts = Objects.requireNonNull(layouts);
        this.credentials = Objects.requireNonNull(credentials);
    }
    static S3Client client(StorageSettings settings, List<ExecutionInterceptor> interceptors) {
        S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(settings.region()))
                // Every request carries the tenant's credential (see creds); the client itself holds none and never reads the default chain.
                .credentialsProvider(AnonymousCredentialsProvider.create())
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(settings.pathStyle()).build())
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .httpClientBuilder(Apache5HttpClient.builder())
                .overrideConfiguration(o -> interceptors.forEach(o::addExecutionInterceptor));
        if (settings.endpoint() != null) {
            builder.endpointOverride(settings.endpoint());
        }
        return builder.build();
    }
    @Override
    public ObjectLocation locate(UUID tenantId, BucketRole role, String key) {
        ObjectLocation location = new ObjectLocation(layouts.layout(tenantId).bucket(role), key);
        ObjectKeys.check(layouts.layout(tenantId), role, location);
        return location;
    }
    @Override
    public ObjectInfo put(UUID tenantId, BucketRole role, ObjectLocation location, Path file, String sha256) {
        checked(tenantId, role, location);
        requireSha(sha256);
        String key = keys.encrypts() ? keys.keyFor(tenantId) : null;
        Digests digests = digest(file);
        if (!digests.sha256().equals(sha256)) {
            throw new StorageException.IntegrityFailure("the file's SHA-256 is not the declared one; nothing was uploaded");
        }
        AwsRequestOverrideConfiguration creds = creds(tenantId);
        PutObjectRequest.Builder builder = PutObjectRequest.builder().bucket(location.bucket()).key(location.key())
                .contentLength(digests.size())
                .contentMD5(Base64.getEncoder().encodeToString(digests.md5()))
                .contentType(role == BucketRole.RAW ? "application/pdf" : "text/plain; charset=utf-8")
                .metadata(Map.of(SHA256_METADATA, sha256))
                .overrideConfiguration(creds);
        if (key != null) {
            builder.serverSideEncryption(ServerSideEncryption.AWS_KMS).ssekmsKeyId(key);
        }
        PutObjectRequest request = builder.build();
        PutObjectResponse response = call(() -> client.putObject(request, RequestBody.fromFile(file)));
        if (key != null && (response.serverSideEncryption() != ServerSideEncryption.AWS_KMS || !key.equals(response.ssekmsKeyId()))) {
            DeleteObjectRequest delete = DeleteObjectRequest.builder().bucket(location.bucket()).key(location.key()).overrideConfiguration(creds)
                    .build();
            try {
                call(() -> client.deleteObject(delete));
            } catch (StorageException e) {
                // nothing references the object, so the orphan reaper deletes it after the grace period
            }
            throw new StorageException.EncryptionNotApplied();
        }
        return new ObjectInfo(location, digests.size(), sha256, null);
    }
    @Override
    public ObjectInfo get(UUID tenantId, BucketRole role, ObjectLocation location, Path target, String expectedSha256) {
        checked(tenantId, role, location);
        requireSha(expectedSha256);
        AwsRequestOverrideConfiguration creds = creds(tenantId);
        GetObjectRequest request = GetObjectRequest.builder().bucket(location.bucket()).key(location.key()).overrideConfiguration(creds).build();
        Path directory = target.toAbsolutePath().getParent();
        Path part;
        try {
            part = Files.createTempFile(directory, ".storage-get-", ".part");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        try {
            GetObjectResponse response;
            MessageDigest sha = sha256();
            long size = 0;
            try (ResponseInputStream<GetObjectResponse> in = call(() -> client.getObject(request));
                    OutputStream out = Files.newOutputStream(part)) {
                response = in.response();
                byte[] buffer = new byte[64 * 1024];
                for (int n; (n = in.read(buffer)) > 0;) {
                    sha.update(buffer, 0, n);
                    out.write(buffer, 0, n);
                    size += n;
                }
            } catch (IOException e) {
                throw new StorageException.Unavailable("the object download was interrupted");
            }
            String actual = HexFormat.of().formatHex(sha.digest());
            String stored = response.metadata().get(SHA256_METADATA);
            if (stored == null) {
                throw new StorageException.IntegrityFailure("the object has no stored SHA-256");
            }
            if (!actual.equals(stored) || !actual.equals(expectedSha256)) {
                throw new StorageException.IntegrityFailure("the downloaded object's SHA-256 is not the stored or the expected one");
            }
            move(part, target);
            return new ObjectInfo(location, size, stored, response.lastModified());
        } finally {
            try {
                Files.deleteIfExists(part);
            } catch (IOException ignored) {
                // the part file is in the caller's directory and holds no credential
            }
        }
    }
    @Override
    public Optional<ObjectInfo> head(UUID tenantId, BucketRole role, ObjectLocation location) {
        checked(tenantId, role, location);
        AwsRequestOverrideConfiguration creds = creds(tenantId);
        HeadObjectRequest request = HeadObjectRequest.builder().bucket(location.bucket()).key(location.key()).overrideConfiguration(creds).build();
        try {
            HeadObjectResponse response = call(() -> client.headObject(request));
            return Optional.of(new ObjectInfo(location, response.contentLength(), response.metadata().get(SHA256_METADATA),
                    response.lastModified()));
        } catch (StorageException.NotFound e) {
            return Optional.empty();
        }
    }
    @Override
    public void delete(UUID tenantId, BucketRole role, ObjectLocation location) {
        checked(tenantId, role, location);
        AwsRequestOverrideConfiguration creds = creds(tenantId);
        DeleteObjectRequest request = DeleteObjectRequest.builder().bucket(location.bucket()).key(location.key()).overrideConfiguration(creds)
                .build();
        call(() -> client.deleteObject(request));
    }
    @Override
    public List<ObjectInfo> listOlderThan(UUID tenantId, BucketRole role, Instant cutoff) {
        Objects.requireNonNull(cutoff, "cutoff");
        TenantLayout layout = layouts.layout(tenantId);
        String bucket = layout.bucket(role);
        String prefix = layout.prefix(role);
        AwsRequestOverrideConfiguration creds = creds(tenantId);
        List<ObjectInfo> older = new ArrayList<>();
        String token = null;
        do {
            ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(bucket).prefix(prefix).continuationToken(token).maxKeys(listPageSize)
                    .overrideConfiguration(creds).build();
            ListObjectsV2Response response = call(() -> client.listObjectsV2(request));
            for (S3Object object : response.contents()) {
                if (!object.lastModified().isBefore(cutoff) || !inPrefix(layout, role, object.key())) {
                    continue;
                }
                older.add(new ObjectInfo(new ObjectLocation(bucket, object.key()), object.size(), null, object.lastModified()));
            }
            token = Boolean.TRUE.equals(response.isTruncated()) ? response.nextContinuationToken() : null;
        } while (token != null);
        older.sort(Comparator.comparing(ObjectInfo::lastModified).thenComparing(info -> info.location().key()));
        return older;
    }
    /** Whether any object exists under the tenant's {@code <tenantId>/<role>/} prefix in its resolved bucket (one ListObjectsV2, max-keys 1). */
    boolean hasAnyObject(UUID tenantId, BucketRole role) {
        TenantLayout layout = layouts.layout(tenantId);
        AwsRequestOverrideConfiguration creds = creds(tenantId);
        ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(layout.bucket(role)).prefix(layout.prefix(role)).maxKeys(1)
                .overrideConfiguration(creds).build();
        return call(() -> client.listObjectsV2(request)).contents().stream().anyMatch(o -> inPrefix(layout, role, o.key()));
    }
    /** The registered process this adapter caches the layout for (task 7.17). */
    public String processId() {
        return processId;
    }
    @Override
    public void close() {
        client.close();
    }
    /** A listed key is returned only if it passes the same key check as a request (the store's prefix filter is not trusted alone). */
    private static boolean inPrefix(TenantLayout layout, BucketRole role, String key) {
        try {
            ObjectKeys.check(layout, role, key);
            return true;
        } catch (StorageException.Refused e) {
            return false;
        }
    }
    private void checked(UUID tenantId, BucketRole role, ObjectLocation location) {
        Objects.requireNonNull(role, "role");
        ObjectKeys.check(layouts.layout(tenantId), role, location);
    }
    private AwsRequestOverrideConfiguration creds(UUID tenantId) {
        StorageCredentials c = credentials.forTenant(tenantId);
        return AwsRequestOverrideConfiguration.builder()
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(c.accessKeyId(), c.secretAccessKey()))).build();
    }
    private static <T> T call(Supplier<T> request) {
        try {
            return request.get();
        } catch (S3Exception e) {
            int status = e.statusCode();
            String code = e.awsErrorDetails() == null ? null : e.awsErrorDetails().errorCode();
            if (status == 401 || status == 403) {
                throw new StorageException.AccessDenied();
            }
            if (status == 404) {
                throw new StorageException.NotFound();
            }
            if ("BadDigest".equals(code) || "InvalidDigest".equals(code)) {
                throw new StorageException.IntegrityFailure("the object store rejected the upload's Content-MD5");
            }
            if (status >= 500) {
                throw new StorageException.Unavailable("the object store answered " + status);
            }
            throw new StorageException.RequestFailed("the object store answered " + status + (code == null ? "" : " " + code));
        } catch (SdkClientException e) {
            throw new StorageException.Unavailable("the object store could not be reached");
        }
    }
    private static void requireSha(String sha256) {
        if (sha256 == null || !SHA256.matcher(sha256).matches()) {
            throw new IllegalArgumentException("a SHA-256 is 64 lowercase hex characters");
        }
    }
    private record Digests(String sha256, byte[] md5, long size) {
    }
    private static Digests digest(Path file) {
        MessageDigest sha = sha256();
        MessageDigest md5;
        try {
            md5 = MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        long size = 0;
        try (InputStream in = Files.newInputStream(file)) {
            byte[] buffer = new byte[64 * 1024];
            for (int n; (n = in.read(buffer)) > 0;) {
                sha.update(buffer, 0, n);
                md5.update(buffer, 0, n);
                size += n;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new Digests(HexFormat.of().formatHex(sha.digest()), md5.digest(), size);
    }
    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
    private static void move(Path part, Path target) {
        try {
            Files.move(part, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            try {
                Files.move(part, target, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException io) {
                throw new UncheckedIOException(io);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
