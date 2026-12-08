package com.kafkalab.orders.infrastructure.jdbc;

import com.kafkalab.events.OrderCreatedAvro;
import com.kafkalab.events.OrderCreatedV1;
import com.kafkalab.orders.application.port.OrderWriter;
import com.kafkalab.orders.domain.Order;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

@Repository
class PostgresOrderWriter implements OrderWriter {
    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;

    PostgresOrderWriter(JdbcClient jdbc, TransactionTemplate transactions) {
        this.jdbc = jdbc;
        this.transactions = transactions;
    }

    @Override
    public void saveWithOutbox(Order order, UUID eventId) {
        var event = new OrderCreatedV1(eventId, order.id(), order.customerId(), order.totalCents(), order.createdAt());
        byte[] payload = OrderCreatedAvro.encode(event);
        var createdAt = OffsetDateTime.ofInstant(order.createdAt(), ZoneOffset.UTC);

        transactions.executeWithoutResult(status -> {
            jdbc.sql("""
                    INSERT INTO sales.orders (id, customer_id, total_cents, created_at)
                    VALUES (:id, :customerId, :totalCents, :createdAt)
                    """)
                    .param("id", order.id())
                    .param("customerId", order.customerId())
                    .param("totalCents", order.totalCents())
                    .param("createdAt", createdAt)
                    .update();
            jdbc.sql("""
                    INSERT INTO sales.outbox (event_id, order_id, payload, created_at)
                    VALUES (:eventId, :orderId, :payload, :createdAt)
                    """)
                    .param("eventId", eventId)
                    .param("orderId", order.id())
                    .param("payload", payload, Types.BINARY)
                    .param("createdAt", createdAt)
                    .update();
        });
    }
}
