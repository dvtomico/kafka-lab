package com.kafkalab.orders.infrastructure.jdbc;

import com.kafkalab.orders.application.port.OutboxStore;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
class PostgresOutbox implements OutboxStore {
    private final JdbcClient jdbc;

    PostgresOutbox(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Optional<PendingEvent> lockNextPending() {
        return jdbc.sql("""
                SELECT event_id, payload
                FROM sales.outbox
                WHERE published_at IS NULL
                ORDER BY created_at, event_id
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """)
                .query((row, rowNumber) ->
                        new PendingEvent(row.getObject("event_id", UUID.class), row.getBytes("payload")))
                .optional();
    }

    @Override
    public void markPublished(UUID eventId) {
        jdbc.sql("""
                UPDATE sales.outbox
                SET published_at = now()
                WHERE event_id = :eventId
                """)
                .param("eventId", eventId)
                .update();
    }
}
