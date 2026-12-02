package com.autoreliance.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Task 4.11 property tests (jqwik, 100 tries each) of Property 34: for any ACL-mapped payload, any permutation of its
 * object keys at every nesting level, any insignificant whitespace, and any \\u escaping of string characters, the
 * contentHash is unchanged. The cross-language half: every variant of the shared corpus
 * (libs/test-vectors/events.json {@code layoutIndependence}, hashed by the contract reference rules) hashes to the
 * reference value, which the Python library's property asserts too. All data is fictional.
 */
class ContentHashLayoutPropertyTest {

    // Feature: autoreliance-phase1-foundation-release-wedge, Property 34: Content hash is independent of JSON layout

    static final JsonMapper MAPPER = JsonMapper.builder().build();
    static final List<JsonNode> CORPUS = corpus();
    static final String[] WHITESPACE = {"", " ", "  ", "\t", "\n", "\r\n", " \n\t "};

    static List<JsonNode> corpus() {
        try {
            Path repo = Path.of("").toAbsolutePath().getParent().getParent().getParent();
            List<JsonNode> out = new ArrayList<>();
            MAPPER.readTree(Files.readString(repo.resolve("libs/test-vectors/events.json"))).get("layoutIndependence").forEach(out::add);
            return List.copyOf(out);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // ------------------------------------------------------------------ generated payloads

    @Provide
    Arbitrary<JsonNode> payloads() {
        Arbitrary<String> keys = Arbitraries.strings().withChars("abzAZ_-09 \u00e4\u20ac\ufb33\u0301").ofMaxLength(4)
                .injectDuplicates(0.2);
        Arbitrary<String> strings = Arbitraries.strings().withCharRange('\u0000', '\u007f').withChars("\u00e4\u20ac\u2028\u90e8\ufb33")
                .ofMaxLength(10);
        Arbitrary<JsonNode> leaf = Arbitraries.oneOf(
                strings.map(s -> MAPPER.getNodeFactory().stringNode(s)),
                Arbitraries.longs().between(-9007199254740991L, 9007199254740991L).map(n -> MAPPER.getNodeFactory().numberNode(n)),
                Arbitraries.of(true, false).map(b -> MAPPER.getNodeFactory().booleanNode(b)),
                Arbitraries.just(MAPPER.getNodeFactory().nullNode()));
        Arbitrary<JsonNode> value = Arbitraries.recursive(() -> leaf, inner -> Arbitraries.oneOf(
                inner.list().ofMaxSize(3).map(items -> {
                    ArrayNode a = MAPPER.createArrayNode();
                    items.forEach(a::add);
                    return (JsonNode) a;
                }),
                Arbitraries.maps(keys, inner).ofMaxSize(4).map(members -> {
                    ObjectNode o = MAPPER.createObjectNode();
                    members.forEach(o::set);
                    return (JsonNode) o;
                })), 3);
        return Arbitraries.maps(keys, value).ofMaxSize(5).map(members -> {
            ObjectNode o = MAPPER.createObjectNode();
            members.forEach(o::set);
            return (JsonNode) o;
        });
    }

    @Property(tries = 100)
    void anyKeyOrderWhitespaceAndEscapingYieldsTheSameContentHash(@ForAll("payloads") JsonNode payload, @ForAll long seed) {
        String expected = CanonicalJson.contentHash(payload);
        Random random = new Random(seed);
        for (int i = 0; i < 5; i++) {
            String text = relayout(payload, random);
            JsonNode reparsed = MAPPER.readTree(text);
            assertThat(CanonicalJson.contentHash(reparsed)).as(text).isEqualTo(expected);
            assertThat(CanonicalJson.canonical(reparsed)).isEqualTo(CanonicalJson.canonical(payload));
        }
    }

    // ------------------------------------------------------------------ the shared corpus (cross-language)

    @Example
    void everyCorpusPayloadHashesToTheReferenceValue() {
        assertThat(CORPUS).hasSizeGreaterThanOrEqualTo(40);
        for (JsonNode c : CORPUS) {
            assertThat(CanonicalJson.canonical(c.get("payload"))).as(c.get("name").asString()).isEqualTo(c.get("canonical").asString());
            assertThat(CanonicalJson.contentHash(c.get("payload"))).as(c.get("name").asString()).isEqualTo(c.get("sha256").asString());
        }
    }

    @Property(tries = 100)
    void everyLayoutOfACorpusPayloadHashesToTheReferenceValue(@ForAll("corpusIndex") int index, @ForAll long seed) {
        JsonNode c = CORPUS.get(index);
        String text = relayout(c.get("payload"), new Random(seed));
        assertThat(CanonicalJson.contentHash(MAPPER.readTree(text))).as(c.get("name").asString() + ": " + text).isEqualTo(c.get("sha256").asString());
    }

    @Provide
    Arbitrary<Integer> corpusIndex() {
        return Arbitraries.integers().between(0, CORPUS.size() - 1);
    }

    // ------------------------------------------------------------------ a JSON writer that varies only the layout

    /** The same JSON value with object keys shuffled at every level, random whitespace, and random \\u escapes. */
    static String relayout(JsonNode node, Random random) {
        StringBuilder out = new StringBuilder();
        write(node, random, out);
        return ws(random) + out + ws(random);
    }

    static void write(JsonNode node, Random random, StringBuilder out) {
        if (node.isObject()) {
            List<String> names = new ArrayList<>(node.propertyNames());
            Collections.shuffle(names, random);
            out.append('{').append(ws(random));
            for (int i = 0; i < names.size(); i++) {
                if (i > 0) {
                    out.append(ws(random)).append(',').append(ws(random));
                }
                string(names.get(i), random, out);
                out.append(ws(random)).append(':').append(ws(random));
                write(node.get(names.get(i)), random, out);
            }
            out.append(ws(random)).append('}');
        } else if (node.isArray()) {
            out.append('[').append(ws(random));
            for (int i = 0; i < node.size(); i++) {
                if (i > 0) {
                    out.append(ws(random)).append(',').append(ws(random));
                }
                write(node.get(i), random, out);
            }
            out.append(ws(random)).append(']');
        } else if (node.isString()) {
            string(node.stringValue(), random, out);
        } else {
            out.append(node.toString()); // numbers, booleans, null
        }
    }

    static void string(String s, Random random, StringBuilder out) {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isHighSurrogate(c) && i + 1 < s.length()) {
                // A surrogate pair is escaped as a unit (two \\u escapes) or not at all.
                char low = s.charAt(++i);
                if (random.nextInt(4) == 0) {
                    out.append(String.format("\\u%04x\\u%04x", (int) c, (int) low));
                } else {
                    out.append(c).append(low);
                }
                continue;
            }
            boolean mustEscape = c == '"' || c == '\\' || c < 0x20;
            if (mustEscape || random.nextInt(4) == 0) {
                out.append(String.format("\\u%04x", (int) c));
            } else {
                out.append(c);
            }
        }
        out.append('"');
    }

    static String ws(Random random) {
        return WHITESPACE[random.nextInt(WHITESPACE.length)];
    }
}
