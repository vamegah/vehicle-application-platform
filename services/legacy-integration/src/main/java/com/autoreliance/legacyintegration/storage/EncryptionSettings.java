package com.autoreliance.legacyintegration.storage;
import java.net.URI;
import java.time.Duration;
import java.util.regex.Pattern;
/**
 * Object-store encryption settings (task 7.10, ADR-015; decided by the user on 2026-12-10): {@code storage.encryption.mode} ({@code sse-kms}
 * or {@code none}), {@code storage.encryption.key-strategy} ({@code per-tenant}, {@code shared}, or {@code none}), and for the KMS key check
 * an optional endpoint and region and a bounded timeout. Mode {@code none} goes only with strategy {@code none} (local development: Garage and
 * SeaweedFS have no SSE-KMS), and {@code sse-kms} only with {@code per-tenant} or {@code shared}; any other pair is a configuration error in
 * every profile. The {@code prod} profile further requires {@code sse-kms} with {@code per-tenant} ({@link EncryptionGuard}).
 * Open item 6 (decided by the user on 2026-12-17): {@code storage.encryption.kms.provider} is {@code aws} (default, the endpoint and region
 * apply) or {@code vault-transit} (Ceph RGW; {@code storage.encryption.kms.vault-transit-mount}, default {@code transit}; the endpoint and
 * region must be absent, and the mode must be {@code sse-kms}).
 */
public record EncryptionSettings(Mode mode, KeyStrategy keyStrategy, URI kmsEndpoint, String kmsRegion, Duration kmsTimeout,
        Provider provider, String vaultTransitMount) {
    private static final Pattern MOUNT = Pattern.compile("^[a-z0-9][a-z0-9_-]*(/[a-z0-9][a-z0-9_-]*)*$");
    public static final String DEFAULT_TRANSIT_MOUNT = "transit";

    public enum Provider {
        AWS("aws"), VAULT_TRANSIT("vault-transit");

        public final String value;

        Provider(String value) {
            this.value = value;
        }

        static Provider of(String value) {
            for (Provider p : values()) {
                if (p.value.equals(value)) {
                    return p;
                }
            }
            throw new IllegalStateException("storage.encryption.kms.provider is aws or vault-transit");
        }
    }

    public enum Mode {
        SSE_KMS("sse-kms"), NONE("none");
        public final String value;
        Mode(String value) {
            this.value = value;
        }
        static Mode of(String value) {
            for (Mode m : values()) {
                if (m.value.equals(value)) {
                    return m;
                }
            }
            throw new IllegalStateException("storage.encryption.mode is sse-kms or none");
        }
    }
    public enum KeyStrategy {
        PER_TENANT("per-tenant"), SHARED("shared"), NONE("none");
        public final String value;
        KeyStrategy(String value) {
            this.value = value;
        }
        static KeyStrategy of(String value) {
            for (KeyStrategy s : values()) {
                if (s.value.equals(value)) {
                    return s;
                }
            }
            throw new IllegalStateException("storage.encryption.key-strategy is per-tenant, shared, or none");
        }
    }
    public static final EncryptionSettings NONE = new EncryptionSettings(Mode.NONE, KeyStrategy.NONE, null, null, Duration.ofSeconds(5));

    /** The AWS KMS provider, as before open item 6. */
    public EncryptionSettings(Mode mode, KeyStrategy keyStrategy, URI kmsEndpoint, String kmsRegion, Duration kmsTimeout) {
        this(mode, keyStrategy, kmsEndpoint, kmsRegion, kmsTimeout, Provider.AWS, null);
    }
    public EncryptionSettings {
        if ((mode == Mode.NONE) != (keyStrategy == KeyStrategy.NONE)) {
            throw new IllegalStateException("storage.encryption.mode " + mode.value + " does not go with key-strategy " + keyStrategy.value
                    + ": mode none goes with key-strategy none, and sse-kms with per-tenant or shared");
        }
        if (kmsTimeout == null || kmsTimeout.isNegative() || kmsTimeout.isZero()) {
            throw new IllegalStateException("storage.encryption.kms.timeout is positive");
        }
        if (kmsEndpoint != null && !("https".equals(kmsEndpoint.getScheme()) || "http".equals(kmsEndpoint.getScheme()))) {
            throw new IllegalStateException("storage.encryption.kms.endpoint is an http or https URI");
        }
        if (provider == null) {
            provider = Provider.AWS;
        }
        if (provider == Provider.VAULT_TRANSIT) {
            if (mode != Mode.SSE_KMS) {
                throw new IllegalStateException("storage.encryption.kms.provider vault-transit goes with mode sse-kms");
            }
            if (kmsEndpoint != null || kmsRegion != null) {
                throw new IllegalStateException("storage.encryption.kms.endpoint and .region apply to the aws provider only");
            }
            if (vaultTransitMount != null && !MOUNT.matcher(vaultTransitMount).matches()) {
                throw new IllegalStateException("storage.encryption.kms.vault-transit-mount is a Vault mount path such as transit");
            }
        } else if (vaultTransitMount != null) {
            throw new IllegalStateException("storage.encryption.kms.vault-transit-mount applies to the vault-transit provider only");
        }
    }
    /** Parses the property values; null mode and strategy mean {@code none}. */
    public static EncryptionSettings of(String mode, String keyStrategy, String kmsEndpoint, String kmsRegion, Duration kmsTimeout) {
        return new EncryptionSettings(Mode.of(mode == null ? "none" : mode), KeyStrategy.of(keyStrategy == null ? "none" : keyStrategy),
                kmsEndpoint == null || kmsEndpoint.isBlank() ? null : URI.create(kmsEndpoint), kmsRegion == null || kmsRegion.isBlank() ? null : kmsRegion,
                kmsTimeout == null ? Duration.ofSeconds(5) : kmsTimeout);
    }
    /** Parses the property values, with the key-check provider; null provider means {@code aws}. */
    public static EncryptionSettings of(String mode, String keyStrategy, String kmsEndpoint, String kmsRegion, Duration kmsTimeout, String provider,
            String vaultTransitMount) {
        return new EncryptionSettings(Mode.of(mode == null ? "none" : mode), KeyStrategy.of(keyStrategy == null ? "none" : keyStrategy),
                kmsEndpoint == null || kmsEndpoint.isBlank() ? null : URI.create(kmsEndpoint), kmsRegion == null || kmsRegion.isBlank() ? null : kmsRegion,
                kmsTimeout == null ? Duration.ofSeconds(5) : kmsTimeout, Provider.of(provider == null || provider.isBlank() ? "aws" : provider),
                vaultTransitMount == null || vaultTransitMount.isBlank() ? null : vaultTransitMount);
    }

    /** The Vault mount of the Transit engine; {@code transit} unless set. */
    public String transitMount() {
        return vaultTransitMount == null ? DEFAULT_TRANSIT_MOUNT : vaultTransitMount;
    }

    public boolean encrypts() {
        return mode == Mode.SSE_KMS;
    }
}
