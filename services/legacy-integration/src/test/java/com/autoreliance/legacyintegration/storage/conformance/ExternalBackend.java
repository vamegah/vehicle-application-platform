package com.autoreliance.legacyintegration.storage.conformance;
import com.autoreliance.legacyintegration.storage.StorageCredentials;
import com.autoreliance.legacyintegration.storage.StorageSettings;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * An external backend of the conformance suite (task 7.9d; decided by the user on 2026-12-10), described by the JSON file named by the
 * environment variable {@value #VARIABLE}. The file is kept outside the repository and holds no secret: each credential names the two
 * environment variables that hold its access key and secret, which an operator or a CI job exports from a non-production Vault path. The
 * same file serves the Java and the Python suite. Everything the checks need must be provisioned beforehand with the production policies of
 * the design; the suite never creates a bucket, a key, or a policy on an external backend. See docs/storage-conformance.md.
 */
public record ExternalBackend(String name, boolean production, boolean smokeTest, StorageSettings settings, boolean prefixPolicies, String env,
        UUID tenantA, UUID tenantB, UUID dedicated, Map<String, StorageCredentials> credentials) {
    public static final String VARIABLE = "STORAGE_CONFORMANCE_BACKEND";
    /** The credentials the file must name: per tenant and role, and the two deliberately over-broad negative-fixture keys. */
    public static final List<String> REQUIRED = List.of("legacy-integration:a", "legacy-integration:b", "legacy-integration:dedicated",
            "data-readiness:a", "data-readiness:b", "data-readiness:dedicated", "negative:data-readiness-over-broad",
            "negative:tenant-b-over-broad");
    private static final Pattern NAME = Pattern.compile("^[a-z0-9][a-z0-9.-]{0,62}$");
    private static final Pattern ENV = Pattern.compile("^[a-z0-9]{2,8}$");
    private static final Pattern VARIABLE_NAME = Pattern.compile("^[A-Z_][A-Z0-9_]{0,127}$");
    private static final Set<String> CREDENTIAL_FIELDS = Set.of("accessKeyIdEnv", "secretAccessKeyEnv");
    public Backend backend() {
        return new Backend(name, prefixPolicies);
    }
    public StorageCredentials credential(String name) {
        return credentials.get(name);
    }
    /** The backend of {@value #VARIABLE}, or empty when the variable is not set (the external suites then do not run). */
    public static Optional<ExternalBackend> fromEnvironment(Function<String, String> environment) throws Exception {
        String file = environment.apply(VARIABLE);
        if (file == null || file.isBlank()) {
            return Optional.empty();
        }
        return Optional.of(load(Path.of(file), environment));
    }
    /** Loads and validates the file; throws {@link IllegalArgumentException} listing every problem. */
    public static ExternalBackend load(Path file, Function<String, String> environment) throws Exception {
        JsonNode root = JsonMapper.builder().build().readTree(Files.readString(file));
        List<String> problems = new ArrayList<>();
        String name = text(root, "name", problems);
        if (name != null && !NAME.matcher(name).matches()) {
            problems.add("name: 1 to 63 lowercase letters, digits, dots, or hyphens");
        }
        boolean production = bool(root, "production", false, problems);
        boolean smokeTest = bool(root, "smokeTest", false, problems);
        String endpoint = text(root, "endpoint", problems);
        String region = text(root, "region", problems);
        boolean pathStyle = bool(root, "pathStyle", true, problems);
        boolean prefixPolicies = bool(root, "prefixPolicies", false, problems);
        if (!root.has("prefixPolicies")) {
            problems.add("prefixPolicies: required (the backend's declared capability)");
        }
        String env = text(root, "env", problems);
        if (env != null && !ENV.matcher(env).matches()) {
            problems.add("env: 2 to 8 lowercase letters or digits");
        }
        URI uri = null;
        if (endpoint != null) {
            try {
                uri = URI.create(endpoint);
                if (!"https".equals(uri.getScheme()) && !"http".equals(uri.getScheme())) {
                    problems.add("endpoint: an http or https URI");
                } else if (production && !"https".equals(uri.getScheme())) {
                    problems.add("endpoint: a backend declared production is reached over https");
                }
            } catch (IllegalArgumentException e) {
                problems.add("endpoint: not a URI");
            }
        }
        JsonNode tenants = root.path("tenants");
        UUID a = tenant(tenants, "a", problems);
        UUID b = tenant(tenants, "b", problems);
        UUID d = tenant(tenants, "dedicated", problems);
        if (a != null && b != null && d != null && new java.util.HashSet<>(List.of(a, b, d)).size() != 3) {
            problems.add("tenants: a, b, and dedicated are three different tenants");
        }
        Map<String, StorageCredentials> credentials = new LinkedHashMap<>();
        JsonNode creds = root.path("credentials");
        if (creds.isObject()) {
            for (var e : creds.properties()) {
                if (!REQUIRED.contains(e.getKey())) {
                    problems.add("credentials." + e.getKey() + ": not a credential of the suite");
                }
            }
        }
        for (String key : REQUIRED) {
            JsonNode c = creds.path(key);
            if (!c.isObject()) {
                problems.add("credentials." + key + ": missing");
                continue;
            }
            boolean wellFormed = true;
            for (var field : c.properties()) {
                if (!CREDENTIAL_FIELDS.contains(field.getKey())) {
                    problems.add("credentials." + key + "." + field.getKey() + ": only accessKeyIdEnv and secretAccessKeyEnv are allowed; "
                            + "a secret is never written into the file");
                    wellFormed = false;
                }
            }
            String idVar = c.path("accessKeyIdEnv").isString() ? c.path("accessKeyIdEnv").asString() : null;
            String secretVar = c.path("secretAccessKeyEnv").isString() ? c.path("secretAccessKeyEnv").asString() : null;
            for (var v : new String[][] {{"accessKeyIdEnv", idVar}, {"secretAccessKeyEnv", secretVar}}) {
                if (v[1] == null || !VARIABLE_NAME.matcher(v[1]).matches()) {
                    problems.add("credentials." + key + "." + v[0] + ": the name of an environment variable (A-Z, 0-9, _)");
                    wellFormed = false;
                }
            }
            if (!wellFormed) {
                continue;
            }
            String id = environment.apply(idVar);
            String secret = environment.apply(secretVar);
            if (id == null || id.isBlank() || secret == null || secret.isBlank()) {
                problems.add("credentials." + key + ": the environment variables " + idVar + " and " + secretVar + " are not both set");
                continue;
            }
            credentials.put(key, new StorageCredentials(id, secret));
        }
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException("the backend file " + file.getFileName() + " is not usable: " + String.join("; ", problems));
        }
        return new ExternalBackend(name, production, smokeTest, new StorageSettings(uri, region, pathStyle), prefixPolicies, env, a, b, d,
                Map.copyOf(credentials));
    }
    private static String text(JsonNode root, String field, List<String> problems) {
        JsonNode n = root.path(field);
        if (!n.isString() || n.asString().isBlank()) {
            problems.add(field + ": required");
            return null;
        }
        return n.asString();
    }
    private static boolean bool(JsonNode root, String field, boolean fallback, List<String> problems) {
        JsonNode n = root.path(field);
        if (n.isMissingNode()) {
            return fallback;
        }
        if (!n.isBoolean()) {
            problems.add(field + ": true or false");
            return fallback;
        }
        return n.asBoolean();
    }
    private static UUID tenant(JsonNode tenants, String field, List<String> problems) {
        JsonNode n = tenants.path(field);
        try {
            UUID id = UUID.fromString(n.asString());
            if (id.toString().equals(n.asString())) {
                return id;
            }
        } catch (RuntimeException e) {
            // reported below
        }
        problems.add("tenants." + field + ": a lowercase UUID");
        return null;
    }
}
