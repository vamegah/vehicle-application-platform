package com.autoreliance.legacyintegration.storage;
import java.net.URI;
/**
 * The deploy-time backend settings (task 7.7): the endpoint (null for the AWS S3 regional endpoint), the region ({@code garage} for Garage),
 * and the path-style flag. Production and local use this one shape; only the values differ. Task 7.7b reads it from
 * {@code kv/platform/storage/settings}.
 */
public record StorageSettings(URI endpoint, String region, boolean pathStyle) {
    public StorageSettings {
        if (region == null || region.isBlank()) {
            throw new IllegalArgumentException("the storage region is required");
        }
        if (endpoint != null && !("https".equals(endpoint.getScheme()) || "http".equals(endpoint.getScheme()))) {
            throw new IllegalArgumentException("the storage endpoint is an http or https URI");
        }
    }
}
