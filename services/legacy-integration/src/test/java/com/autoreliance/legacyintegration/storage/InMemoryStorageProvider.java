package com.autoreliance.legacyintegration.storage;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
/**
 * The test double of the StorageProvider port (task 7.7), in test sources only: production and local development use
 * {@link S3StorageProvider}. It applies the same layout and key checks and the same SHA-256 rules, holds objects in memory, and stamps
 * last-modified times from an injectable clock.
 */
public final class InMemoryStorageProvider implements StorageProvider {
    private record Stored(byte[] bytes, String sha256, Instant lastModified) {
    }
    private final LayoutResolver layouts;
    private final Clock clock;
    private final Map<ObjectLocation, Stored> objects = new ConcurrentHashMap<>();
    public InMemoryStorageProvider(LayoutResolver layouts, Clock clock) {
        this.layouts = layouts;
        this.clock = clock;
    }
    @Override
    public ObjectLocation locate(UUID tenantId, BucketRole role, String key) {
        ObjectLocation location = new ObjectLocation(layouts.layout(tenantId).bucket(role), key);
        ObjectKeys.check(layouts.layout(tenantId), role, location);
        return location;
    }
    @Override
    public ObjectInfo put(UUID tenantId, BucketRole role, ObjectLocation location, Path file, String sha256) {
        ObjectKeys.check(layouts.layout(tenantId), role, location);
        byte[] bytes = read(file);
        if (!sha(bytes).equals(sha256)) {
            throw new StorageException.IntegrityFailure("the file's SHA-256 is not the declared one; nothing was uploaded");
        }
        Stored stored = new Stored(bytes, sha256, clock.instant());
        objects.put(location, stored);
        return new ObjectInfo(location, bytes.length, sha256, null);
    }
    @Override
    public ObjectInfo get(UUID tenantId, BucketRole role, ObjectLocation location, Path target, String expectedSha256) {
        ObjectKeys.check(layouts.layout(tenantId), role, location);
        Stored stored = objects.get(location);
        if (stored == null) {
            throw new StorageException.NotFound();
        }
        if (!sha(stored.bytes()).equals(stored.sha256()) || !stored.sha256().equals(expectedSha256)) {
            throw new StorageException.IntegrityFailure("the downloaded object's SHA-256 is not the stored or the expected one");
        }
        try {
            Files.write(target, stored.bytes());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new ObjectInfo(location, stored.bytes().length, stored.sha256(), stored.lastModified());
    }
    @Override
    public Optional<ObjectInfo> head(UUID tenantId, BucketRole role, ObjectLocation location) {
        ObjectKeys.check(layouts.layout(tenantId), role, location);
        Stored stored = objects.get(location);
        return stored == null ? Optional.empty()
                : Optional.of(new ObjectInfo(location, stored.bytes().length, stored.sha256(), stored.lastModified()));
    }
    @Override
    public void delete(UUID tenantId, BucketRole role, ObjectLocation location) {
        ObjectKeys.check(layouts.layout(tenantId), role, location);
        objects.remove(location);
    }
    @Override
    public List<ObjectInfo> listOlderThan(UUID tenantId, BucketRole role, Instant cutoff) {
        TenantLayout layout = layouts.layout(tenantId);
        return objects.entrySet().stream()
                .filter(e -> e.getKey().bucket().equals(layout.bucket(role)) && e.getKey().key().startsWith(layout.prefix(role)))
                .filter(e -> e.getValue().lastModified().isBefore(cutoff))
                .map(e -> new ObjectInfo(e.getKey(), e.getValue().bytes().length, null, e.getValue().lastModified()))
                .sorted(Comparator.comparing(ObjectInfo::lastModified).thenComparing(i -> i.location().key())).toList();
    }
    private static byte[] read(Path file) {
        try {
            return Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
    private static String sha(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
