package com.autoreliance.legacyintegration.web;
import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * The response schemas of contracts/openapi/legacy-integration.yaml as JSON Schema 2020-12 (OpenAPI 3.1), with every {@code $ref} into the
 * same file or contracts/openapi/common/components.yaml inlined, so a test validates a response against exactly what the contract says
 * (task 7.6).
 */
final class ContractSchemas {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Path OPENAPI = Path.of("").toAbsolutePath().getParent().getParent().resolve("contracts/openapi");
    private static final Map<Path, Map<String, Object>> FILES = new HashMap<>();
    private static final Map<String, Schema> SCHEMAS = new HashMap<>();
    private ContractSchemas() {
    }
    /** A schema of components/schemas of legacy-integration.yaml, for example ConnectorListEnvelope. */
    static synchronized Schema schema(String name) {
        return SCHEMAS.computeIfAbsent(name, n -> compile(OPENAPI.resolve("legacy-integration.yaml"), "/components/schemas/" + n));
    }
    /** A schema of components/schemas of admin.yaml, for example LayoutCacheEnvelope or AdminProblem (task 7.17). */
    static synchronized Schema admin(String name) {
        return SCHEMAS.computeIfAbsent("admin#" + name, n -> compile(OPENAPI.resolve("admin.yaml"), "/components/schemas/" + name));
    }
    static synchronized Schema problem() {
        return SCHEMAS.computeIfAbsent("#problem", n -> compile(OPENAPI.resolve("common/components.yaml"), "/components/schemas/Problem"));
    }
    static List<String> errors(Schema schema, JsonNode body) {
        List<String> out = new ArrayList<>();
        for (Error e : schema.validate(body, ctx -> ctx.executionConfig(c -> c.formatAssertionsEnabled(true)))) {
            out.add(e.toString());
        }
        return out;
    }
    private static Schema compile(Path file, String pointer) {
        Object inlined = inline(at(load(file), pointer), file, 0);
        return SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12).getSchema(JSON.valueToTree(inlined));
    }
    @SuppressWarnings("unchecked")
    private static Map<String, Object> load(Path file) {
        return FILES.computeIfAbsent(file.normalize(), f -> {
            try {
                return (Map<String, Object>) new Yaml().load(Files.readString(f));
            } catch (java.io.IOException e) {
                throw new IllegalStateException(e);
            }
        });
    }
    @SuppressWarnings("unchecked")
    private static Object at(Map<String, Object> document, String pointer) {
        Object node = document;
        for (String part : pointer.substring(1).split("/")) {
            node = ((Map<String, Object>) node).get(part.replace("~1", "/").replace("~0", "~"));
            if (node == null) {
                throw new IllegalStateException("no " + pointer);
            }
        }
        return node;
    }
    @SuppressWarnings("unchecked")
    private static Object inline(Object node, Path file, int depth) {
        if (depth > 64) {
            throw new IllegalStateException("a $ref cycle");
        }
        if (node instanceof Map<?, ?> map) {
            Object ref = map.get("$ref");
            if (ref instanceof String r) {
                int hash = r.indexOf('#');
                Path target = hash == 0 ? file : file.getParent().resolve(r.substring(0, hash)).normalize();
                Object resolved = inline(at(load(target), r.substring(hash + 1)), target, depth + 1);
                if (map.size() == 1) {
                    return resolved;
                }
                Map<String, Object> merged = new LinkedHashMap<>((Map<String, Object>) resolved);
                map.forEach((k, v) -> {
                    if (!k.equals("$ref")) {
                        merged.put((String) k, inline(v, file, depth + 1));
                    }
                });
                return merged;
            }
            Map<String, Object> out = new LinkedHashMap<>();
            map.forEach((k, v) -> out.put((String) k, inline(v, file, depth + 1)));
            return out;
        }
        if (node instanceof List<?> list) {
            List<Object> out = new ArrayList<>();
            list.forEach(v -> out.add(inline(v, file, depth + 1)));
            return out;
        }
        return node;
    }
}
