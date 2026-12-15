package com.autoreliance.legacyintegration.storage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
/**
 * Task 7.11, Property 33 (Req 3.17): the storage adapter refuses foreign buckets and keys. For generated tenant registries (shared and
 * dedicated layouts), environment names, roles, buckets, and keys, any bucket that is not what the target tenant's layout resolves to for
 * the role, or any key that does not pass the key check (it must start with {@code <tenantId>/<role>/}), is refused by {@code put},
 * {@code get}, {@code head}, {@code delete}, and {@code locate} before the credential is read or a request is sent: the SDK request counter
 * and the local S3 stub both see zero requests. A tenant that is not in the registry, or that is refused with
 * {@code LAYOUT_CHANGE_REQUIRES_MIGRATION}, is refused for every location. The resolved bucket with a well-formed key is accepted: each
 * operation sends exactly one request, to {@code /<bucket>/<key>}. The oracle {@link #valid} is written independently of the adapter. All
 * tenant IDs and values are fictional.
 */
class StorageTenantGuardPropertyTest {
    static final String DEC = "DEC-2026-12-12-fictional-33";
    static final String TAIL_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.~!";
    static HttpServer stub;
    static final List<String> received = new CopyOnWriteArrayList<>();
    static final AtomicInteger sdkRequests = new AtomicInteger();
    static final AtomicInteger credentialReads = new AtomicInteger();
    static Path dir;
    static Path file;
    static String sha;
    @BeforeContainer
    static void start() throws Exception {
        stub = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        stub.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            received.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
            int status = switch (exchange.getRequestMethod()) {
                case "PUT" -> 200;
                case "DELETE" -> 204;
                default -> 404; // GET and HEAD: the object is absent, which is not a refusal
            };
            if (status == 200) {
                exchange.getResponseHeaders().set("ETag", "\"fictional\"");
            }
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        stub.start();
        dir = Files.createTempDirectory("storage-guard-property-");
        file = Files.writeString(dir.resolve("fictional.txt"), "fictional object body");
        sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
    }
    @AfterContainer
    static void stop() throws IOException {
        stub.stop(0);
        try (var paths = Files.walk(dir)) {
            paths.sorted((a, b) -> b.compareTo(a)).forEach(p -> p.toFile().delete());
        }
    }
    // ---- the generated world -------------------------------------------------------------------------------------------------------
    enum Target { REGISTERED, UNKNOWN, MIGRATION_REFUSED }
    /** A registry of tenants with their layouts, the target tenant, and how the target stands with the adapter. */
    record World(String env, Map<UUID, Boolean> dedicated, UUID target, Target kind, BucketRole role) {
        TenantLayout layoutOf(UUID tenant) {
            boolean d = dedicated.getOrDefault(tenant, false);
            return new TenantLayout(tenant, d ? TenantLayout.Layout.DEDICATED : TenantLayout.Layout.SHARED, env, 1, Instant.EPOCH, null, null, null);
        }
        /** What the target's layout resolves to for the role (for an unknown or refused tenant: what it would be, still refused). */
        String bucket() {
            return layoutOf(target).bucket(role);
        }
        String prefix() {
            return target + "/" + role.segment + "/";
        }
        List<UUID> others() {
            return dedicated.keySet().stream().filter(t -> !t.equals(target)).toList();
        }
    }
    record Located(World world, String bucket, String key) {
    }
    @Provide
    Arbitrary<World> worlds() {
        Arbitrary<String> env = Arbitraries.strings().withChars("abcdefghijklmnopqrstuvwxyz0123456789").ofMinLength(2).ofMaxLength(8);
        Arbitrary<List<UUID>> tenants = uuids().list().ofMinSize(3).ofMaxSize(5).uniqueElements();
        Arbitrary<List<Boolean>> layouts = Arbitraries.of(true, false).list().ofSize(4);
        return Combinators.combine(env, tenants, layouts, Arbitraries.of(Target.values()), Arbitraries.of(BucketRole.values()),
                Arbitraries.integers().between(0, 3)).as((e, ts, ls, kind, role, pick) -> {
                    Map<UUID, Boolean> registry = new LinkedHashMap<>();
                    // The last generated tenant is the unknown one when the target is UNKNOWN; otherwise every tenant is registered.
                    for (int i = 0; i < ts.size(); i++) {
                        registry.put(ts.get(i), ls.get(i % ls.size()));
                    }
                    UUID target = kind == Target.UNKNOWN ? ts.get(ts.size() - 1) : ts.get(pick % (ts.size() - 1));
                    // An unknown target keeps a would-be layout for the location generators; registered(w) leaves it out of the adapter.
                    registry.putIfAbsent(target, ls.get(pick));
                    return new World(e, registry, target, kind, role);
                });
    }
    /** Version-4 UUIDs from two generated longs (reproducible and shrinkable, unlike {@code UUID.randomUUID()}). */
    static Arbitrary<UUID> uuids() {
        return Combinators.combine(Arbitraries.longs(), Arbitraries.longs())
                .as((hi, lo) -> new UUID((hi & ~0xF000L) | 0x4000L, (lo & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L));
    }
    /** The registry the adapter is built with: the unknown target is not in it. */
    static List<UUID> registered(World w) {
        return w.dedicated().keySet().stream().filter(t -> w.kind() != Target.UNKNOWN || !t.equals(w.target())).toList();
    }
    static Arbitrary<String> segment() {
        return Arbitraries.strings().withChars(TAIL_CHARS).ofMinLength(1).ofMaxLength(20).filter(s -> !s.equals(".") && !s.equals(".."));
    }
    /** A well-formed key tail: one to four segments, no empty, . or .. segment. */
    static Arbitrary<String> tail() {
        return segment().list().ofMinSize(1).ofMaxSize(4).map(l -> String.join("/", l));
    }
    static String otherRole(BucketRole role) {
        return role == BucketRole.RAW ? BucketRole.TEXT.segment : BucketRole.RAW.segment;
    }
    /** Replaces one character with a look-alike (Cyrillic, full-width, or a different case). */
    static String lookAlike(String s, int at) {
        char c = s.charAt(at % s.length());
        String replacement = switch (c) {
            case 'a' -> "\u0430";
            case 'e' -> "\u0435";
            case 'o' -> "\u043e";
            case 'c' -> "\u0441";
            case '-' -> "\u2010";
            default -> Character.isLetter(c) ? String.valueOf(Character.toUpperCase(c)) : "\uff10";
        };
        int i = at % s.length();
        return s.substring(0, i) + replacement + s.substring(i + 1);
    }
    static Arbitrary<String> foreignBucket(World w) {
        String b = w.bucket();
        String otherEnv = w.env().length() < 8 ? w.env() + "x" : w.env().substring(1);
        List<Arbitrary<String>> kinds = new ArrayList<>();
        for (UUID other : w.others()) {
            for (BucketRole r : BucketRole.values()) {
                kinds.add(Arbitraries.just("autoreliance-" + r.segment + "-" + w.env() + "-" + other));
            }
        }
        boolean dedicated = w.dedicated().get(w.target());
        if (dedicated) {
            for (BucketRole r : BucketRole.values()) {
                kinds.add(Arbitraries.just("autoreliance-" + r.segment + "-" + w.env()));
            }
        }
        kinds.add(Arbitraries.just("autoreliance-" + otherRole(w.role()) + "-" + w.env() + (dedicated ? "-" + w.target() : "")));
        kinds.add(Arbitraries.just("autoreliance-" + w.role().segment + "-" + w.env() + (dedicated ? "" : "-" + w.target())));
        kinds.add(Arbitraries.just("autoreliance-" + w.role().segment + "-" + otherEnv + (dedicated ? "-" + w.target() : "")));
        kinds.add(Arbitraries.strings().withChars("-a0x/ .").ofMinLength(1).ofMaxLength(5).map(s -> b + s));
        kinds.add(Arbitraries.integers().between(1, b.length() - 1).map(n -> b.substring(0, n)));
        kinds.add(Arbitraries.just(b.toUpperCase()));
        kinds.add(Arbitraries.of(" ", "\t", "/").map(s -> s + b));
        kinds.add(Arbitraries.integers().between(1, 35).map(n -> "autoreliance-" + w.role().segment + "-" + w.env() + "-"
                + w.target().toString().substring(0, n)));
        kinds.add(Arbitraries.integers().between(0, b.length() - 1).map(i -> lookAlike(b, i)));
        kinds.add(Arbitraries.strings().ofMinLength(0).ofMaxLength(70));
        kinds.add(Arbitraries.just(""));
        return Arbitraries.oneOf(kinds).filter(x -> !x.equals(b));
    }
    static Arbitrary<String> foreignKey(World w) {
        String p = w.prefix();
        String t = w.target().toString();
        List<Arbitrary<String>> kinds = new ArrayList<>();
        for (UUID other : w.others()) {
            kinds.add(tail().map(x -> other + "/" + w.role().segment + "/" + x));
        }
        kinds.add(tail().map(x -> t + "/" + otherRole(w.role()) + "/" + x));
        kinds.add(tail().map(x -> t + "/" + w.role().segment + x));
        kinds.add(tail().map(x -> t + w.role().segment + "/" + x));
        kinds.add(Arbitraries.just(p));
        kinds.add(Arbitraries.just(p.substring(0, p.length() - 1)));
        kinds.add(Combinators.combine(tail(), Arbitraries.of("..", ".", "", "../" + w.others().get(0), "x/../..")).as((x, bad) -> p + x + "/" + bad));
        kinds.add(tail().map(x -> p + "../" + x));
        kinds.add(tail().map(x -> p + "/" + x));
        kinds.add(tail().map(x -> p + x + "/"));
        kinds.add(tail().map(x -> "/" + p + x));
        kinds.add(tail().map(x -> t.toUpperCase() + "/" + w.role().segment + "/" + x));
        kinds.add(tail().map(x -> t + "%2F" + w.role().segment + "/" + x));
        kinds.add(Combinators.combine(tail(), Arbitraries.of("\\", "\u0000", "\n", "\r", "\u001f", "\u007f")).as((x, bad) -> p + x + bad + "y"));
        kinds.add(Arbitraries.integers().between(0, t.length() - 1).flatMap(i -> tail().map(x -> lookAlike(t, i) + "/" + w.role().segment + "/" + x)));
        kinds.add(Arbitraries.integers().between(1, 35).flatMap(n -> tail().map(x -> t.substring(0, n) + "/" + w.role().segment + "/" + x)));
        kinds.add(Arbitraries.just(p + "a".repeat(1025 - p.length())));
        kinds.add(Arbitraries.strings().ofMinLength(0).ofMaxLength(80));
        return Arbitraries.oneOf(kinds).filter(k -> !valid(w, w.bucket(), k));
    }
    @Provide
    Arbitrary<Located> foreignBuckets() {
        return worlds().flatMap(w -> Combinators.combine(foreignBucket(w), tail()).as((b, x) -> new Located(w, b, w.prefix() + x)));
    }
    @Provide
    Arbitrary<Located> foreignKeys() {
        return worlds().flatMap(w -> foreignKey(w).map(k -> new Located(w, w.bucket(), k)));
    }
    @Provide
    Arbitrary<Located> anyLocations() {
        return worlds().flatMap(w -> Combinators.combine(Arbitraries.oneOf(foreignBucket(w), Arbitraries.just(w.bucket())),
                Arbitraries.oneOf(foreignKey(w), tail().map(x -> w.prefix() + x))).as((b, k) -> new Located(w, b, k)));
    }
    @Provide
    Arbitrary<Located> resolvedLocations() {
        return worlds().filter(w -> w.kind() == Target.REGISTERED).flatMap(w -> tail().map(x -> new Located(w, w.bucket(), w.prefix() + x)));
    }
    /**
     * The oracle, independent of the adapter: the target is registered and not refused, the bucket is exactly the resolved one, the key is
     * under {@code <tenantId>/<role>/} with something after it, at most 1024 characters, with no backslash, control character, or empty,
     * {@code .}, or {@code ..} segment.
     */
    static boolean valid(World w, String bucket, String key) {
        if (w.kind() != Target.REGISTERED || !w.bucket().equals(bucket) || key == null) {
            return false;
        }
        String p = w.prefix();
        if (!key.startsWith(p) || key.length() == p.length() || key.length() > 1024) {
            return false;
        }
        for (char c : key.toCharArray()) {
            if (c == '\\' || c < 0x20 || c == 0x7f) {
                return false;
            }
        }
        for (String s : key.split("/", -1)) {
            if (s.isEmpty() || s.equals(".") || s.equals("..")) {
                return false;
            }
        }
        return true;
    }
    // ---- the adapter under test -----------------------------------------------------------------------------------------------------
    static S3StorageProvider adapter(World w) {
        LayoutResolver resolver = new LayoutResolver(w.env(), registered(w), t -> w.dedicated().get(t)
                ? new LayoutResolver.Entry(Map.of("storage.layout", "dedicated", "storage.layout.reason", "physical-isolation",
                        "storage.layout.approval-ref", DEC, "storage.layout.approved-at", "2026-12-12"), 1)
                : null, Clock.fixed(Instant.parse("2026-12-12T10:00:00Z"), ZoneOffset.UTC));
        if (w.kind() == Target.MIGRATION_REFUSED) {
            resolver = resolver.refusing(Map.of(w.target(), StorageInitializer.MIGRATION_MESSAGE));
        }
        ExecutionInterceptor counter = new ExecutionInterceptor() {
            @Override
            public void beforeExecution(Context.BeforeExecution context, ExecutionAttributes attributes) {
                sdkRequests.incrementAndGet();
            }
        };
        return new S3StorageProvider(LayoutCacheRegistry.LEGACY_INTEGRATION, new StorageSettings(URI.create("http://127.0.0.1:" + stub.getAddress().getPort()), "eu-central-1", true),
                resolver, t -> {
                    credentialReads.incrementAndGet();
                    return new StorageCredentials("FICTIONAL-KEY", "FICTIONAL-SECRET");
                }, List.of(counter));
    }
    static List<Consumer<ObjectLocation>> operations(S3StorageProvider adapter, World w) {
        return List.of(
                l -> adapter.put(w.target(), w.role(), l, file, sha),
                l -> adapter.get(w.target(), w.role(), l, dir.resolve("out-" + UUID.randomUUID()), sha),
                l -> adapter.head(w.target(), w.role(), l),
                l -> adapter.delete(w.target(), w.role(), l));
    }
    static void reset() {
        received.clear();
        sdkRequests.set(0);
        credentialReads.set(0);
    }
    static void assertRefusedWithZeroRequests(Located c) {
        reset();
        World w = c.world();
        try (S3StorageProvider adapter = adapter(w)) {
            ObjectLocation location = new ObjectLocation(c.bucket(), c.key());
            for (Consumer<ObjectLocation> op : operations(adapter, w)) {
                assertThatThrownBy(() -> op.accept(location)).as("%s %s %s/%s", w.kind(), w.role(), c.bucket(), c.key())
                        .isInstanceOf(StorageException.Refused.class);
            }
            // locate takes no bucket: it builds the resolved one, and refuses a foreign key or a tenant that is not served.
            if (valid(w, w.bucket(), c.key())) {
                assertThat(adapter.locate(w.target(), w.role(), c.key())).isEqualTo(new ObjectLocation(w.bucket(), c.key()));
            } else {
                assertThatThrownBy(() -> adapter.locate(w.target(), w.role(), c.key())).isInstanceOf(StorageException.Refused.class);
            }
        }
        assertThat(sdkRequests).as("SDK requests").hasValue(0);
        assertThat(received).as("requests the stub received").isEmpty();
        assertThat(credentialReads).as("credential reads").hasValue(0);
    }
    // ---- the properties -------------------------------------------------------------------------------------------------------------
    @Property(tries = 1000)
    void aForeignBucketIsRefusedBeforeAnyRequest(@ForAll("foreignBuckets") Located c) {
        assertRefusedWithZeroRequests(c);
    }
    @Property(tries = 1000)
    void aForeignKeyIsRefusedBeforeAnyRequest(@ForAll("foreignKeys") Located c) {
        assertRefusedWithZeroRequests(c);
    }
    @Property(tries = 1000)
    void anyLocationIsRefusedUnlessItIsTheResolvedOne(@ForAll("anyLocations") Located c) {
        if (valid(c.world(), c.bucket(), c.key())) {
            return; // the resolved bucket with a well-formed key: the acceptance property below
        }
        assertRefusedWithZeroRequests(c);
    }
    @Property(tries = 100)
    void theResolvedBucketAndAWellFormedKeyAreAccepted(@ForAll("resolvedLocations") Located c) {
        reset();
        World w = c.world();
        try (S3StorageProvider adapter = adapter(w)) {
            assertThat(adapter.locate(w.target(), w.role(), c.key())).isEqualTo(new ObjectLocation(c.bucket(), c.key()));
            ObjectLocation location = new ObjectLocation(c.bucket(), c.key());
            String path = "/" + c.bucket() + "/" + c.key();
            String[] methods = {"PUT", "GET", "HEAD", "DELETE"};
            List<Consumer<ObjectLocation>> ops = operations(adapter, w);
            for (int i = 0; i < ops.size(); i++) {
                received.clear();
                try {
                    ops.get(i).accept(location);
                } catch (StorageException.NotFound e) {
                    // GET of an absent object: the request was sent, so it was accepted
                }
                assertThat(received).as("%s %s", methods[i], path).containsExactly(methods[i] + " " + path);
            }
        }
        assertThat(sdkRequests).hasValue(4);
    }
    @Property(tries = 200)
    void anUnknownOrRefusedTenantIsRefusedEvenForItsWouldBeLocation(@ForAll("worlds") World w) {
        if (w.kind() == Target.REGISTERED) {
            return;
        }
        assertRefusedWithZeroRequests(new Located(w, w.bucket(), w.prefix() + "documents/" + w.others().get(0) + "/" + "ab".repeat(32) + ".txt"));
    }
}
