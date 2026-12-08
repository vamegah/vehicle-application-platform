package com.autoreliance.legacyintegration.connector;
import java.util.Map;
/**
 * A connector's credential for one tenant, read at run time (from Vault in task 7.2b, kv/tenants/{tenantId}/connectors/{connectorName}) and
 * held only for that run. It never appears in configuration, logs, events, or exceptions: {@link #toString()} prints no value.
 */
public final class ConnectorCredential {
    /** The empty credential of a connector that needs none ({@link Connector#needsCredential()}). */
    public static final ConnectorCredential NONE = new ConnectorCredential(Map.of());
    private final Map<String, String> fields;
    public ConnectorCredential(Map<String, String> fields) {
        this.fields = Map.copyOf(fields);
    }
    public String get(String field) {
        return fields.get(field);
    }
    @Override
    public String toString() {
        return "ConnectorCredential[" + fields.size() + " fields, redacted]";
    }
    /** Where a run gets its credential; implemented with Spring Vault in task 7.2b. */
    @FunctionalInterface
    public interface Source {
        ConnectorCredential credentialFor(String tenantId, String connectorName);
    }
}
