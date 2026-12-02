package com.autoreliance.observability;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.CallOptions;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.catalina.startup.Tomcat;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.tomcat.util.descriptor.web.FilterDef;
import org.apache.tomcat.util.descriptor.web.FilterMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Task 4.5 acceptance test with the in-memory exporter: one trace spans an HTTP call (java.net.http client, embedded
 * Tomcat with the tracing filter), a Kafka hop (the Kafka image of platform/docker-compose.yml), and a gRPC call
 * (in-process server), each span the child of the previous one. Also the consumer-lag gauge against the same broker.
 */
class TraceAcrossTransportsTest {

    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent().getParent();
    static final String ROUTE = "/api/v1/release-assurance/evidence";
    static final String TOPIC = "observability-test";
    static final InMemorySpanExporter EXPORTER = InMemorySpanExporter.create();
    static final Telemetry TELEMETRY = Telemetry.create("release-assurance", EXPORTER, false);
    static final PlatformMetrics METRICS = new PlatformMetrics("release-assurance");
    static final MethodDescriptor.Marshaller<String> STRING = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(String value) {
            return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public String parse(InputStream stream) {
            try {
                return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    };
    static final MethodDescriptor<String, String> VALIDATE = MethodDescriptor.<String, String>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName("autoreliance.configuration.v1.ConfigValidationService/Validate")
            .setRequestMarshaller(STRING).setResponseMarshaller(STRING).build();

    static KafkaContainer kafka;
    static KafkaProducer<String, String> producer;
    static Tomcat tomcat;
    static Server grpcServer;
    static ManagedChannel channel;
    static final AtomicReference<String> grpcHandlerTrace = new AtomicReference<>();

    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+profiles:.*\\R)?(?:\\s+#.*\\R)*\\s+image:\\s*(\\S+)")
                .matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image");
        }
        return m.group(1);
    }

    @BeforeAll
    static void start() throws Exception {
        kafka = new KafkaContainer(DockerImageName.parse(composeImage("kafka")).asCompatibleSubstituteFor("apache/kafka"));
        kafka.start();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1), new NewTopic("lag-test", 1, (short) 1))).all().get();
        }
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producer = new KafkaProducer<>(p);
        KafkaTracing kafkaTracing = new KafkaTracing(TELEMETRY, METRICS);

        tomcat = new Tomcat();
        tomcat.setPort(0);
        tomcat.setBaseDir(Files.createTempDirectory("tomcat").toString());
        org.apache.catalina.Context ctx = tomcat.addContext("", null);
        Tomcat.addServlet(ctx, "evidence", new HttpServlet() {
            @Override
            protected void doPost(HttpServletRequest req, HttpServletResponse res) {
                req.setAttribute(HttpServerTracingFilter.ROUTE_ATTRIBUTE, ROUTE); // what Spring MVC sets
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d:fictional", "{}");
                Span span = kafkaTracing.inject(record);
                try {
                    producer.send(record).get();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                } finally {
                    span.end();
                }
                res.setStatus(202);
            }
        });
        ctx.addServletMappingDecoded(ROUTE, "evidence");
        FilterDef def = new FilterDef();
        def.setFilterName("tracing");
        def.setFilter(new HttpServerTracingFilter(TELEMETRY, METRICS, Set.of("/api/v1/release-assurance/health")));
        ctx.addFilterDef(def);
        FilterMap map = new FilterMap();
        map.setFilterName("tracing");
        map.addURLPattern("/*");
        ctx.addFilterMap(map);
        tomcat.getConnector();
        tomcat.start();

        GrpcTracing grpc = new GrpcTracing(TELEMETRY);
        String name = "obs-" + UUID.randomUUID();
        ServerServiceDefinition service = ServerServiceDefinition.builder("autoreliance.configuration.v1.ConfigValidationService")
                .addMethod(VALIDATE, ServerCalls.asyncUnaryCall((req, out) -> {
                    grpcHandlerTrace.set(Span.current().getSpanContext().getTraceId());
                    out.onNext("valid");
                    out.onCompleted();
                })).build();
        grpcServer = InProcessServerBuilder.forName(name).directExecutor()
                .addService(ServerInterceptors.intercept(service, grpc.serverInterceptor())).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterAll
    static void stop() throws Exception {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (grpcServer != null) {
            grpcServer.shutdownNow();
        }
        if (tomcat != null) {
            tomcat.stop();
            tomcat.destroy();
        }
        if (producer != null) {
            producer.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    @BeforeEach
    void reset() {
        EXPORTER.reset();
    }

    static KafkaConsumer<String, String> consumer(String group) {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return new KafkaConsumer<>(c);
    }

    @Test
    void oneTraceSpansAnHttpCallAKafkaHopAndAGrpcCall() throws Exception {
        String rootTrace;
        Span root = TELEMETRY.tracer().spanBuilder("test request").startSpan();
        try (Scope ignored = root.makeCurrent()) {
            rootTrace = root.getSpanContext().getTraceId();
            int port = tomcat.getConnector().getLocalPort();
            HttpResponse<String> response = new HttpClientTracing(TELEMETRY).send(HttpClient.newHttpClient(),
                    HttpRequest.newBuilder(URI.create("http://localhost:" + port + ROUTE)).POST(HttpRequest.BodyPublishers.noBody()),
                    "POST", ROUTE, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(202);
        } finally {
            root.end();
        }

        ConsumerRecord<String, String> record = null;
        try (KafkaConsumer<String, String> c = consumer("observability-test-" + UUID.randomUUID())) {
            c.subscribe(Set.of(TOPIC));
            long deadline = System.currentTimeMillis() + 30_000;
            while (record == null && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(500))) {
                    record = r;
                }
            }
        }
        assertThat(record).isNotNull();
        Span consume = new KafkaTracing(TELEMETRY, METRICS).consumerSpan(TOPIC, "configuration-assurance.test", record.headers());
        try (Scope ignored = consume.makeCurrent()) {
            String answer = ClientCalls.blockingUnaryCall(ClientInterceptors.intercept(channel, new GrpcTracing(TELEMETRY).clientInterceptor()),
                    VALIDATE, CallOptions.DEFAULT, "fictional-snapshot");
            assertThat(answer).isEqualTo("valid");
        } finally {
            consume.end();
        }

        List<SpanData> spans = EXPORTER.getFinishedSpanItems();
        assertThat(spans).extracting(SpanData::getTraceId).containsOnly(rootTrace);
        assertThat(grpcHandlerTrace.get()).isEqualTo(rootTrace);
        SpanData httpClient = only(spans, SpanKind.CLIENT, "POST " + ROUTE);
        SpanData httpServer = only(spans, SpanKind.SERVER, "POST " + ROUTE);
        SpanData produce = only(spans, SpanKind.PRODUCER, TOPIC + " publish");
        SpanData consumer = only(spans, SpanKind.CONSUMER, TOPIC + " process");
        SpanData grpcClient = only(spans, SpanKind.CLIENT, VALIDATE.getFullMethodName());
        SpanData grpcServerSpan = only(spans, SpanKind.SERVER, VALIDATE.getFullMethodName());
        assertThat(httpServer.getParentSpanId()).isEqualTo(httpClient.getSpanId());
        assertThat(produce.getParentSpanId()).isEqualTo(httpServer.getSpanId());
        assertThat(consumer.getParentSpanId()).isEqualTo(produce.getSpanId());
        assertThat(grpcClient.getParentSpanId()).isEqualTo(consumer.getSpanId());
        assertThat(grpcServerSpan.getParentSpanId()).isEqualTo(grpcClient.getSpanId());
        assertThat(METRICS.scrape()).contains("autoreliance_http_server_requests_total{context=\"release-assurance\",method=\"POST\",route=\""
                + ROUTE + "\",status_class=\"2xx\"}");
    }

    static SpanData only(List<SpanData> spans, SpanKind kind, String name) {
        List<SpanData> found = spans.stream().filter(s -> s.getKind() == kind && s.getName().equals(name)).toList();
        assertThat(found).as(kind + " " + name).hasSize(1);
        return found.get(0);
    }

    @Test
    void consumerLagIsEndOffsetMinusCommittedOffset() throws Exception {
        for (int i = 0; i < 5; i++) {
            producer.send(new ProducerRecord<>("lag-test", "k", "v" + i)).get();
        }
        String group = "lag-group-" + UUID.randomUUID();
        try (KafkaConsumer<String, String> c = consumer(group)) {
            c.commitSync(Map.of(new TopicPartition("lag-test", 0), new OffsetAndMetadata(2)));
        }
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            var lag = new ConsumerLagMonitor(admin, group, METRICS, Duration.ofSeconds(30)).sample();
            assertThat(lag).containsEntry(new TopicPartition("lag-test", 0), 3L);
        }
        assertThat(METRICS.scrape()).contains("autoreliance_kafka_consumer_lag{consumer_group=\"" + group
                + "\",context=\"release-assurance\",partition=\"0\",topic=\"lag-test\"} 3.0");
    }
}
