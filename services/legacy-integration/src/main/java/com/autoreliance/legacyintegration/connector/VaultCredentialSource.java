package com.autoreliance.legacyintegration.connector;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.vault.core.VaultKeyValueOperations;
import org.springframework.vault.core.VaultKeyValueOperationsSupport.KeyValueBackend;
import org.springframework.vault.core.VaultOperations;
import org.springframework.vault.support.VaultResponse;
/**
 * Connector credentials from Vault through Spring Vault (task 7.2b, Req 3.5, 21.8): {@code kv/tenants/<tenantId>/connectors/<connectorName>}
 * (KV version 2), read at the start of every run and held only by that run; nothing is cached. The legacy-integration token's policy can
 * read these paths and nothing of another context. A missing secret, a field that is not a string, or a Vault error fails the run closed
 * ({@link ConnectorRunner.CredentialUnavailable}, reason credential-unavailable); the exception names neither the path nor a value.
 */
public final class VaultCredentialSource implements ConnectorCredential.Source {
    public static final String MOUNT = "kv";
    private static final Pattern CONNECTOR = Pattern.compile("^[a-z][a-z0-9-]{0,63}$");
    private final VaultKeyValueOperations kv;
    public VaultCredentialSource(VaultOperations vault) {
        this.kv = vault.opsForKeyValue(MOUNT, KeyValueBackend.KV_2);
    }
    static String path(String tenantId, String connectorName) {
        String tenant = UUID.fromString(tenantId).toString();
        if (!tenant.equals(tenantId) || !CONNECTOR.matcher(connectorName).matches()) {
            throw new IllegalArgumentException("not a tenant id or connector name");
        }
        return "tenants/" + tenant + "/connectors/" + connectorName;
    }
    @Override
    public ConnectorCredential credentialFor(String tenantId, String connectorName) {
        VaultResponse response;
        try {
            response = kv.get(path(tenantId, connectorName));
        } catch (RuntimeException e) {
            throw new ConnectorRunner.CredentialUnavailable("the connector credential could not be read");
        }
        if (response == null || response.getData() == null || response.getData().isEmpty()) {
            throw new ConnectorRunner.CredentialUnavailable("no connector credential is stored");
        }
        Map<String, String> fields = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : response.getData().entrySet()) {
            if (!(e.getValue() instanceof String value)) {
                throw new ConnectorRunner.CredentialUnavailable("a connector credential field is not a string");
            }
            fields.put(e.getKey(), value);
        }
        return new ConnectorCredential(fields);
    }
}
