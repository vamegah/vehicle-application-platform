package com.autoreliance.inbox;

import com.autoreliance.events.EventCatalog;
import com.autoreliance.events.EventIds;
import com.autoreliance.events.EventValidator;
import com.autoreliance.events.EventValidator.InboundResult;
import com.autoreliance.events.EventValidator.Status;
import com.autoreliance.events.TraceHeaders;
import com.autoreliance.events.TraceHeaders.TraceContext;
import com.autoreliance.inbox.DeadLetterRecords.FailureKind;
import com.autoreliance.outbox.OutboxWriter;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Idempotent inbox consumer base (task 4.3, Req 17.1, 17.2, 17.4, 17.5). A plain kafka-clients loop with manual
 * offset commits; each context supplies the {@link EventHandler} and runs {@link #pollOnce} on its own thread.
 *
 * <p>Per record, in this order:
 * <ol>
 *   <li>A reserved Phase 2 to 4 event type ({@link EventCatalog#RESERVED}) is acknowledged and skipped.</li>
 *   <li>An invalid record ({@code schema-invalid}) or a known type with an unsupported version
 *       ({@code unsupported-version}) goes to {@code dlt.<consumer-group-id>} at once, with the reason.</li>
 *   <li>A record whose envelope tenant is not authorized for this consumer, or differs from the {@code {tenantId}:}
 *       prefix of its Kafka key, goes to the dead-letter topic ({@code tenant-mismatch}), and an
 *       {@code audit.event.recorded} event (action {@code event.tenant-mismatch}, result {@code denied}, envelope
 *       tenant = the claimed tenant) is written through the outbox. No inbox row is written for it, so a forged
 *       record cannot pre-empt the real event's eventId.</li>
 *   <li>Otherwise one transaction per attempt sets {@code app.tenant_id}, inserts the inbox row keyed by
 *       {@code (consumer_group, tenant_id, event_id)} and runs the handler. A row that already exists means the
 *       event was processed: nothing else happens. A failed attempt rolls back everything; after
 *       {@code maxAttempts} the record goes to the dead-letter topic ({@code processing-failed}).</li>
 * </ol>
 * The offset is committed only after the database commit or the dead-letter acknowledgement. If neither can happen
 * (database or broker unavailable), {@link #pollOnce} seeks back to the record and throws, so it is redelivered.
 * A record whose tenant cannot be determined is logged and counted ({@link #undeliverableCount}), not dead-lettered
 * (dead-letter.yaml).
 *
 * <p>A record without a valid {@code traceparent} gets a new trace context, flagged in
 * {@link InboundEvent#traceAttributes()}.
 */
public final class InboxConsumer {

    /** Immutable consumer settings. {@code sourceContext} is the audit record's sourceContext. */
    public record Settings(String schema, String consumerGroup, String sourceContext, Set<String> topics, int maxAttempts,
            Duration backoff, Duration deadLetterTimeout) {
        public Settings {
            if (!SCHEMA.matcher(schema).matches()) {
                throw new IllegalArgumentException("not a context schema name: " + schema);
            }
            if (consumerGroup == null || !GROUP.matcher(consumerGroup).matches()) {
                throw new IllegalArgumentException("not a consumer group id: " + consumerGroup);
            }
            if (topics == null || topics.isEmpty()) {
                throw new IllegalArgumentException("a consumer subscribes to at least one topic");
            }
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("maxAttempts must be positive");
            }
            topics = Set.copyOf(topics);
        }

        /** Defaults of the design: 3 attempts, 200 ms initial backoff (doubled per attempt), 30 s dead-letter timeout. */
        public static Settings of(String schema, String consumerGroup, String sourceContext, Set<String> topics) {
            return new Settings(schema, consumerGroup, sourceContext, topics, 3, Duration.ofMillis(200), Duration.ofSeconds(30));
        }
    }

    public enum Kind { PROCESSED, DUPLICATE, RESERVED_IGNORED, DEAD_LETTERED, UNDELIVERABLE }

    /** What happened to one record. {@code failureKind} is set for DEAD_LETTERED only. */
    public record Outcome(Kind kind, UUID eventId, FailureKind failureKind, int attempts) {
    }

    /** Thrown when a record can neither be committed nor dead-lettered; the record is redelivered. */
    public static final class DeliveryException extends RuntimeException {
        DeliveryException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    static final UUID DEAD_LETTER_NAMESPACE = UUID.fromString("3c1d6a52-8f0e-4b7a-9e2d-5a4f6c7b8d90");
    static final UUID AUDIT_NAMESPACE = UUID.fromString("b6e2f0a4-1c7d-4e95-8a3b-2d9f6e1c4a70");
    private static final Pattern SCHEMA = Pattern.compile("^[a-z][a-z_]*$");
    private static final Pattern GROUP = Pattern.compile("^[a-z0-9][a-z0-9.-]*$");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final System.Logger LOG = System.getLogger(InboxConsumer.class.getName());

    private final DataSource dataSource;
    private final Settings settings;
    private final Supplier<Set<UUID>> authorizedTenants;
    private final Consumer<String, byte[]> consumer;
    private final Producer<String, byte[]> deadLetterProducer;
    private final EventHandler handler;
    private final OutboxWriter outbox;
    private final InboxObserver observer;
    private final AtomicLong undeliverable = new AtomicLong();

    /**
     * @param dataSource         connects as the context role (the one that owns the schema's inbox and outbox)
     * @param authorizedTenants  the tenants this consumer may process, read on every record (from configuration)
     * @param consumer           created with {@link #consumerProperties}; this class does not close it
     * @param deadLetterProducer an idempotent producer (OutboxRelay.producerProperties); this class does not close it
     */
    public InboxConsumer(DataSource dataSource, Settings settings, Supplier<Set<UUID>> authorizedTenants,
            Consumer<String, byte[]> consumer, Producer<String, byte[]> deadLetterProducer, EventHandler handler) {
        this(dataSource, settings, authorizedTenants, consumer, deadLetterProducer, handler, InboxObserver.NONE);
    }

    /** As above, with an {@link InboxObserver} for tracing and metrics (task 4.5). */
    public InboxConsumer(DataSource dataSource, Settings settings, Supplier<Set<UUID>> authorizedTenants,
            Consumer<String, byte[]> consumer, Producer<String, byte[]> deadLetterProducer, EventHandler handler,
            InboxObserver observer) {
        this.observer = observer == null ? InboxObserver.NONE : observer;
        this.dataSource = dataSource;
        this.settings = settings;
        this.authorizedTenants = authorizedTenants;
        this.consumer = consumer;
        this.deadLetterProducer = deadLetterProducer;
        this.handler = handler;
        this.outbox = new OutboxWriter(settings.schema());
    }

    /** Consumer settings: manual commits, read committed, string keys, byte values, earliest offset for a new group. */
    public static Properties consumerProperties(String bootstrapServers, String consumerGroup, String clientId) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroup);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return p;
    }

    public Settings settings() {
        return settings;
    }

    /** Subscribes the consumer to the configured topics. */
    public void subscribe() {
        consumer.subscribe(settings.topics());
    }

    /** Records whose tenant could not be determined (logged, not dead-lettered). */
    public long undeliverableCount() {
        return undeliverable.get();
    }

    /** Polls once and handles every record, committing each offset after its outcome is durable. */
    public List<Outcome> pollOnce(Duration timeout) {
        ConsumerRecords<String, byte[]> records = consumer.poll(timeout);
        List<Outcome> out = new ArrayList<>();
        List<TopicPartition> partitions = new ArrayList<>(records.partitions());
        for (int i = 0; i < partitions.size(); i++) {
            TopicPartition tp = partitions.get(i);
            for (ConsumerRecord<String, byte[]> r : records.records(tp)) {
                Outcome o;
                try {
                    o = process(r);
                } catch (RuntimeException | SQLException e) {
                    consumer.seek(tp, r.offset());
                    for (TopicPartition later : partitions.subList(i + 1, partitions.size())) {
                        consumer.seek(later, records.records(later).get(0).offset());
                    }
                    throw e instanceof DeliveryException d ? d : new DeliveryException("record " + tp + "@" + r.offset() + " not handled", e);
                }
                consumer.commitSync(Map.of(tp, new OffsetAndMetadata(r.offset() + 1)));
                out.add(o);
            }
        }
        return out;
    }

    /** Handles one record; does not commit its offset. */
    public Outcome process(ConsumerRecord<String, byte[]> r) throws SQLException {
        JsonNode parsed = parse(r.value());
        String type = parsed != null && parsed.path("eventType").isString() ? parsed.get("eventType").stringValue() : null;
        if (type != null && EventCatalog.RESERVED.contains(type)) {
            LOG.log(System.Logger.Level.INFO, "reserved event type {0} at {1}-{2}@{3} acknowledged without a consumer",
                    type, r.topic(), r.partition(), r.offset());
            return new Outcome(Kind.RESERVED_IGNORED, eventIdOf(parsed), null, 0);
        }
        InboundResult v = r.value() == null
                ? new InboundResult(Status.INVALID, null, List.of("record value is empty"))
                : EventValidator.validateInbound(r.value());
        Instant now = now();
        if (v.status() == Status.INVALID) {
            return deadLetter(r, parsed, FailureKind.SCHEMA_INVALID, "the record failed envelope validation", v.errors(), 1, now, now);
        }
        if (v.status() == Status.UNSUPPORTED_VERSION) {
            return deadLetter(r, parsed, FailureKind.UNSUPPORTED_VERSION, String.join("; ", v.errors()), v.errors(), 1, now, now);
        }
        JsonNode event = v.event();
        UUID eventId = UUID.fromString(event.get("eventId").asString());
        UUID tenant = UUID.fromString(event.get("tenantId").asString());
        Map.Entry<TraceContext, Map<String, String>> trace = resolveTrace(r.headers(), eventId);
        InboundEvent inbound = new InboundEvent(event, eventId, tenant, event.get("eventType").asString(), event.get("version").asInt(),
                r.topic(), r.partition(), r.offset(), r.key(), trace.getKey(), trace.getValue());
        try (InboxObserver.Processing processing = observer.start(inbound, settings.consumerGroup())) {
            InboundEvent traced = processing.trace() == null || processing.trace().equals(inbound.trace()) ? inbound
                    : new InboundEvent(event, eventId, tenant, inbound.eventType(), inbound.version(), r.topic(), r.partition(), r.offset(),
                            r.key(), processing.trace(), inbound.traceAttributes());
            Optional<String> mismatch = tenantMismatch(tenant, r.key());
            Outcome outcome = mismatch.isPresent() ? rejectTenant(r, traced, mismatch.get()) : processWithRetries(r, traced);
            processing.outcome(outcome);
            return outcome;
        }
    }

    // ------------------------------------------------------------------ processing

    private Outcome processWithRetries(ConsumerRecord<String, byte[]> r, InboundEvent e) throws SQLException {
        Instant first = null;
        Instant last = null;
        String lastError = null;
        for (int attempt = 1; attempt <= settings.maxAttempts(); attempt++) {
            try (Connection c = dataSource.getConnection()) {
                c.setAutoCommit(false);
                try {
                    setTenant(c, e.tenantId());
                    if (!insertInbox(c, e.eventId(), e.tenantId())) {
                        c.commit();
                        return new Outcome(Kind.DUPLICATE, e.eventId(), null, attempt);
                    }
                    handler.handle(c, e);
                    c.commit();
                    return new Outcome(Kind.PROCESSED, e.eventId(), null, attempt);
                } catch (Exception ex) {
                    rollbackQuietly(c);
                    throw ex;
                }
            } catch (Exception ex) {
                last = now();
                first = first == null ? last : first;
                lastError = describe(ex);
                LOG.log(System.Logger.Level.WARNING, "attempt {0} of {1} for event {2} in {3} failed: {4}", attempt,
                        settings.maxAttempts(), e.eventId(), settings.consumerGroup(), lastError);
                if (attempt < settings.maxAttempts()) {
                    sleep(settings.backoff().multipliedBy(1L << Math.min(attempt - 1, 16)));
                }
            }
        }
        return deadLetter(r, e.envelope(), FailureKind.PROCESSING_FAILED, lastError, List.of(), settings.maxAttempts(), first, last);
    }

    private Optional<String> tenantMismatch(UUID tenant, String key) {
        Set<UUID> authorized = authorizedTenants.get();
        if (authorized == null || !authorized.contains(tenant)) {
            return Optional.of("tenant " + tenant + " is not authorized for consumer group " + settings.consumerGroup());
        }
        String prefix = key == null || key.indexOf(':') < 0 ? null : key.substring(0, key.indexOf(':'));
        if (!tenant.toString().equals(prefix)) {
            return Optional.of("the Kafka key tenant prefix " + (prefix == null ? "(none)" : prefix)
                    + " differs from the envelope tenantId " + tenant);
        }
        return Optional.empty();
    }

    private Outcome rejectTenant(ConsumerRecord<String, byte[]> r, InboundEvent e, String reason) throws SQLException {
        Instant now = now();
        Outcome o = deadLetter(r, e.envelope(), FailureKind.TENANT_MISMATCH, reason, List.of(), 1, now, now);
        ObjectNode audit = auditEvent(r, e, reason, now);
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                setTenant(c, e.tenantId());
                outbox.write(c, audit, e.trace());
                c.commit();
            } catch (SQLException ex) {
                rollbackQuietly(c);
                if (!"23505".equals(ex.getSQLState())) {
                    throw ex;
                }
                // The audit event of this record position is already in the outbox (redelivery after a crash).
            } catch (RuntimeException ex) {
                rollbackQuietly(c);
                throw ex;
            }
        }
        return o;
    }

    private ObjectNode auditEvent(ConsumerRecord<String, byte[]> r, InboundEvent e, String reason, Instant now) {
        String at = now.toString();
        ObjectNode payload = MAPPER.createObjectNode();
        payload.put("sourceContext", settings.sourceContext());
        payload.putObject("actor").put("type", "service").put("id", settings.consumerGroup());
        payload.put("action", "event.tenant-mismatch");
        payload.put("resourceType", "event");
        payload.put("resourceId", e.eventId().toString());
        payload.put("result", "denied");
        payload.put("occurredAt", at);
        payload.put("traceId", e.trace().traceparent().substring(3, 35));
        payload.putObject("details").put("consumerGroup", settings.consumerGroup()).put("eventType", e.eventType())
                .put("topic", r.topic()).put("reason", reason);
        ObjectNode audit = MAPPER.createObjectNode();
        audit.put("eventId", EventIds.uuid5(AUDIT_NAMESPACE, position(r) + "|tenant-mismatch").toString());
        audit.put("eventType", "audit.event.recorded");
        audit.put("version", 1);
        audit.put("tenantId", e.tenantId().toString());
        audit.put("occurredAt", at);
        audit.set("payload", payload);
        return audit;
    }

    // ------------------------------------------------------------------ dead letters

    private Outcome deadLetter(ConsumerRecord<String, byte[]> r, JsonNode envelope, FailureKind kind, String reason,
            List<String> errors, int attempts, Instant first, Instant last) {
        UUID eventId = eventIdOf(envelope);
        Optional<UUID> tenant = tenantOf(envelope, r.key());
        if (tenant.isEmpty()) {
            undeliverable.incrementAndGet();
            LOG.log(System.Logger.Level.ERROR, "record {0} ({1}) has no determinable tenant; not dead-lettered: {2}",
                    position(r), kind.wire(), reason);
            return new Outcome(Kind.UNDELIVERABLE, eventId, kind, attempts);
        }
        ObjectNode record = MAPPER.createObjectNode();
        record.put("deadLetterId", EventIds.uuid5(DEAD_LETTER_NAMESPACE, position(r)).toString());
        record.put("tenantId", tenant.get().toString());
        record.put("consumerGroup", settings.consumerGroup());
        record.put("originalTopic", r.topic());
        record.put("originalPartition", r.partition());
        record.put("originalOffset", r.offset());
        if (r.key() == null) {
            record.putNull("originalKey");
        } else {
            record.put("originalKey", r.key());
        }
        if (eventId == null) {
            record.putNull("originalEventId");
        } else {
            record.put("originalEventId", eventId.toString());
        }
        JsonNode version = envelope == null ? null : envelope.get("version");
        if (version != null && version.isIntegralNumber()) {
            record.put("originalVersion", version.intValue());
        } else {
            record.putNull("originalVersion");
        }
        record.put("failureKind", kind.wire());
        record.put("failureReason", reason == null || reason.isEmpty() ? kind.wire() : truncate(reason));
        if (!errors.isEmpty()) {
            var array = record.putArray("validationErrors");
            errors.forEach(array::add);
        }
        record.put("attempts", attempts);
        record.put("firstFailedAt", first.toString());
        record.put("lastFailedAt", last.toString());
        ObjectNode headers = record.putObject("originalHeaders");
        for (Header h : r.headers()) {
            headers.put(h.key(), h.value() == null ? "" : new String(h.value(), StandardCharsets.UTF_8));
        }
        String text = r.value() == null ? "" : utf8(r.value());
        record.put("originalValue", text != null ? text : Base64.getEncoder().encodeToString(r.value()));
        record.put("originalValueEncoding", text != null ? "utf-8" : "base64");
        DeadLetterRecords.validate(record);
        ProducerRecord<String, byte[]> out = new ProducerRecord<>(DeadLetterRecords.topicFor(settings.consumerGroup()), r.key(),
                MAPPER.writeValueAsBytes(record));
        TraceHeaders.extract(r.headers()).ifPresent(t -> TraceHeaders.inject(out.headers(), t));
        try {
            deadLetterProducer.send(out).get(settings.deadLetterTimeout().toNanos(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException | TimeoutException ex) {
            throw new DeliveryException("dead-letter send for " + position(r) + " failed", ex instanceof ExecutionException ? ex.getCause() : ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new DeliveryException("interrupted while dead-lettering " + position(r), ex);
        }
        observer.deadLettered(settings.consumerGroup(), r.topic(), kind);
        LOG.log(System.Logger.Level.WARNING, "record {0} dead-lettered to {1} ({2}): {3}", position(r),
                DeadLetterRecords.topicFor(settings.consumerGroup()), kind.wire(), reason);
        return new Outcome(Kind.DEAD_LETTERED, eventId, kind, attempts);
    }

    // ------------------------------------------------------------------ helpers

    /** The record's trace context, or a new W3C context with the missing-context attributes. */
    static Map.Entry<TraceContext, Map<String, String>> resolveTrace(Headers headers, UUID eventId) {
        Optional<TraceContext> existing = TraceHeaders.extract(headers);
        if (existing.isPresent()) {
            return Map.entry(existing.get(), Map.of());
        }
        byte[] traceId = new byte[16];
        byte[] spanId = new byte[8];
        do {
            RANDOM.nextBytes(traceId);
            RANDOM.nextBytes(spanId);
        } while (isZero(traceId) || isZero(spanId));
        HexFormat hex = HexFormat.of();
        TraceContext fresh = new TraceContext("00-" + hex.formatHex(traceId) + "-" + hex.formatHex(spanId) + "-01", null);
        return Map.entry(fresh, Map.of(InboundEvent.TRACE_ORIGIN, InboundEvent.TRACE_ORIGIN_MISSING,
                InboundEvent.TRACE_EVENT_ID, eventId.toString()));
    }

    private void setTenant(Connection c, UUID tenant) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
            ps.setString(1, tenant.toString());
            ps.execute();
        }
    }

    private boolean insertInbox(Connection c, UUID eventId, UUID tenant) throws SQLException {
        String sql = "INSERT INTO " + settings.schema() + ".inbox_event (event_id, tenant_id, consumer_group) VALUES (?, ?, ?) "
                + "ON CONFLICT DO NOTHING";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, eventId);
            ps.setObject(2, tenant);
            ps.setString(3, settings.consumerGroup());
            return ps.executeUpdate() == 1;
        }
    }

    private static Optional<UUID> tenantOf(JsonNode envelope, String key) {
        Optional<UUID> fromEnvelope = envelope == null ? Optional.empty() : uuid(envelope.path("tenantId").asString(null));
        if (fromEnvelope.isPresent()) {
            return fromEnvelope;
        }
        return key == null || key.indexOf(':') < 0 ? Optional.empty() : uuid(key.substring(0, key.indexOf(':')));
    }

    private static UUID eventIdOf(JsonNode envelope) {
        return envelope == null ? null : uuid(envelope.path("eventId").asString(null)).orElse(null);
    }

    private static Optional<UUID> uuid(String value) {
        if (value == null) {
            return Optional.empty();
        }
        try {
            UUID u = UUID.fromString(value);
            return u.toString().equals(value) ? Optional.of(u) : Optional.empty();
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    private static JsonNode parse(byte[] value) {
        if (value == null) {
            return null;
        }
        try {
            JsonNode n = MAPPER.readTree(value);
            return n != null && n.isObject() ? n : null;
        } catch (JacksonException e) {
            return null;
        }
    }

    private static String utf8(byte[] value) {
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(value)).toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    private String position(ConsumerRecord<String, byte[]> r) {
        return settings.consumerGroup() + "|" + r.topic() + "|" + r.partition() + "|" + r.offset();
    }

    private static boolean isZero(byte[] b) {
        for (byte x : b) {
            if (x != 0) {
                return false;
            }
        }
        return true;
    }

    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private static String describe(Exception ex) {
        String m = ex.getMessage();
        return ex.getClass().getSimpleName() + (m == null ? "" : ": " + m);
    }

    private static String truncate(String s) {
        return s.length() > 1000 ? s.substring(0, 1000) : s;
    }

    private static void rollbackQuietly(Connection c) {
        try {
            c.rollback();
        } catch (SQLException ignored) {
            // the connection is discarded
        }
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d.toMillis());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new DeliveryException("interrupted during retry backoff", ex);
        }
    }
}
