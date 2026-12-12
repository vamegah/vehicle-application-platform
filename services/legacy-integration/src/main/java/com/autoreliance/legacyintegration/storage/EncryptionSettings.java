package com.autoreliance.legacyintegration.storage;
import java.net.URI;
import java.time.Duration;
/**
 * Object-store encryption settings (task 7.10, ADR-015; decided by the user on 2026-12-10): {@code storage.encryption.mode} ({@code sse-kms}
 * or {@code none}), {@code storage.encryption.key-strategy} ({@code per-tenant}, {@code shared}, or {@code none}), and for the KMS key check
 * an optional endpoint and region and a bounded timeout. Mode {@code none} goes only with strategy {@code none} (local development: Garage and
 * SeaweedFS have no SSE-KMS), and {@code sse-kms} only with {@code per-tenant} or {@code shared}; any other pair is a configuration error in
 * every profile. The {@code prod} profile further requires {@code sse-kms} with {@code per-tenant} ({@link EncryptionGuard}).
 */
public record EncryptionSettings(Mode mode, KeyStrategy keyStrategy, URI kmsEndpoint, String kmsRegion, Duration kmsTimeout) {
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
    }
    /** Parses the property values; null mode and strategy mean {@code none}. */
    public static EncryptionSettings of(String mode, String keyStrategy, String kmsEndpoint, String kmsRegion, Duration kmsTimeout) {
        return new EncryptionSettings(Mode.of(mode == null ? "none" : mode), KeyStrategy.of(keyStrategy == null ? "none" : keyStrategy),
                kmsEndpoint == null || kmsEndpoint.isBlank() ? null : URI.create(kmsEndpoint), kmsRegion == null || kmsRegion.isBlank() ? null : kmsRegion,
                kmsTimeout == null ? Duration.ofSeconds(5) : kmsTimeout);
    }
    public boolean encrypts() {
        return mode == Mode.SSE_KMS;
    }
}
