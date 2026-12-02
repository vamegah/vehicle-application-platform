package com.autoreliance.outbox;

import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Publishes pending outbox rows to Kafka at least once (task 4.2, Req 17.4). One {@link #publishPending} call locks a
 * batch of unpublished rows ({@code FOR UPDATE SKIP LOCKED}, so a second relay instance takes other rows), sends
 * each with its stored topic, partition key, and headers, waits for every acknowledgement, and only then sets
 * {@code published_at} and commits. A crash or error before that commit leaves the rows pending, so they are sent
 * again on the next call: delivery is at least once, and consumers deduplicate on eventId (task 4.3). A row whose
 * send fails stays pending with {@code attempts} and {@code last_error} updated.
 *
 * <p>The data source must connect as the context's relay role ({@code <schema>_relay}), which reads every tenant's
 * outbox rows and nothing else. Scheduling (Spring {@code @Scheduled} in Java contexts) is the caller's.
 */
public final class OutboxRelay {

    private static final Pattern SCHEMA = Pattern.compile("^[a-z][a-z_]*$");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final DataSource relayDataSource;
    private final String schema;
    private final Producer<String, byte[]> producer;
    private final int batchSize;
    private final Duration sendTimeout;
    private final Consumer<List<UUID>> afterSend;

    public OutboxRelay(DataSource relayDataSource, String schema, Producer<String, byte[]> producer, int batchSize, Duration sendTimeout) {
        this(relayDataSource, schema, producer, batchSize, sendTimeout, ids -> { });
    }

    /** {@code afterSend} runs after the broker acknowledged a batch and before it is marked published (tests use it). */
    public OutboxRelay(DataSource relayDataSource, String schema, Producer<String, byte[]> producer, int batchSize, Duration sendTimeout,
            Consumer<List<UUID>> afterSend) {
        if (!SCHEMA.matcher(schema).matches()) {
            throw new IllegalArgumentException("not a context schema name: " + schema);
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        this.relayDataSource = relayDataSource;
        this.schema = schema;
        this.producer = producer;
        this.batchSize = batchSize;
        this.sendTimeout = sendTimeout;
        this.afterSend = afterSend;
    }

    /** Producer settings for the relay: idempotent, all in-sync replicas acknowledge, string keys, byte values. */
    public static Properties producerProperties(String bootstrapServers, String clientId) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return p;
    }

    /** Result of one relay pass. */
    public record Result(int published, int failed) {
    }

    private record Pending(UUID id, String topic, String key, JsonNode headers, String payload) {
    }

    public Result publishPending() throws SQLException {
        try (Connection c = relayDataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                List<Pending> batch = lockBatch(c);
                if (batch.isEmpty()) {
                    c.commit();
                    return new Result(0, 0);
                }
                Map<UUID, Future<RecordMetadata>> sent = new LinkedHashMap<>();
                for (Pending p : batch) {
                    ProducerRecord<String, byte[]> record = new ProducerRecord<>(p.topic(), p.key(), p.payload().getBytes(StandardCharsets.UTF_8));
                    p.headers().properties().forEach(h -> record.headers().add(new RecordHeader(h.getKey(),
                            h.getValue().asString().getBytes(StandardCharsets.US_ASCII))));
                    sent.put(p.id(), producer.send(record));
                }
                producer.flush();
                List<UUID> published = new ArrayList<>();
                Map<UUID, String> failed = new LinkedHashMap<>();
                long deadline = System.nanoTime() + sendTimeout.toNanos();
                for (var e : sent.entrySet()) {
                    try {
                        e.getValue().get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                        published.add(e.getKey());
                    } catch (ExecutionException | TimeoutException ex) {
                        Throwable cause = ex instanceof ExecutionException ? ex.getCause() : ex;
                        failed.put(e.getKey(), cause.getClass().getSimpleName() + ": " + cause.getMessage());
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        throw new SQLException("interrupted while waiting for Kafka acknowledgements", ex);
                    }
                }
                afterSend.accept(List.copyOf(published));
                markPublished(c, published);
                markFailed(c, failed);
                c.commit();
                return new Result(published.size(), failed.size());
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            }
        }
    }

    private List<Pending> lockBatch(Connection c) throws SQLException {
        String sql = "SELECT id, topic, partition_key, headers::text, payload::text FROM " + schema + ".outbox "
                + "WHERE published_at IS NULL ORDER BY created_at, id LIMIT ? FOR UPDATE SKIP LOCKED";
        List<Pending> out = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setInt(1, batchSize);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new Pending(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3),
                            MAPPER.readTree(rs.getString(4)), rs.getString(5)));
                }
            }
        }
        return out;
    }

    private void markPublished(Connection c, List<UUID> ids) throws SQLException {
        if (ids.isEmpty()) {
            return;
        }
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + schema + ".outbox SET published_at = now() WHERE id = ANY (?)")) {
            Array array = c.createArrayOf("uuid", ids.toArray());
            ps.setArray(1, array);
            ps.executeUpdate();
        }
    }

    private void markFailed(Connection c, Map<UUID, String> failed) throws SQLException {
        if (failed.isEmpty()) {
            return;
        }
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + schema + ".outbox SET attempts = attempts + 1, last_error = ? WHERE id = ?")) {
            for (var e : failed.entrySet()) {
                ps.setString(1, e.getValue().length() > 1000 ? e.getValue().substring(0, 1000) : e.getValue());
                ps.setObject(2, e.getKey());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }
}
