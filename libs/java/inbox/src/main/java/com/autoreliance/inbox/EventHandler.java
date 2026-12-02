package com.autoreliance.inbox;

import java.sql.Connection;

/**
 * Applies the state change of one inbound event. It runs on the inbox transaction's connection, after the inbox row
 * is inserted and with {@code app.tenant_id} set to the event's tenant, so the inbox row, the state change, and any
 * event the handler writes to the outbox ({@code OutboxWriter}) commit together or not at all. A thrown exception
 * rolls all of it back; the consumer retries and then dead-letters the record.
 */
@FunctionalInterface
public interface EventHandler {
    void handle(Connection connection, InboundEvent event) throws Exception;
}
