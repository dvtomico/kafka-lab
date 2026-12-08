package com.kafkalab.loyalty.infrastructure.jdbc;

import com.kafkalab.loyalty.application.port.LoyaltyStore;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
class PostgresLoyaltyStore implements LoyaltyStore {
    private final JdbcClient jdbc;

    PostgresLoyaltyStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public boolean recordEvent(UUID eventId) {
        return jdbc.sql("""
                INSERT INTO loyalty.inbox (event_id)
                VALUES (:eventId)
                ON CONFLICT (event_id) DO NOTHING
                """)
                .param("eventId", eventId)
                .update() == 1;
    }

    @Override
    public void addPoints(UUID customerId, long points) {
        jdbc.sql("""
                INSERT INTO loyalty.customer_points (customer_id, points)
                VALUES (:customerId, :points)
                ON CONFLICT (customer_id) DO UPDATE
                SET points = customer_points.points + EXCLUDED.points
                """)
                .param("customerId", customerId)
                .param("points", points)
                .update();
    }

    @Override
    public long pointsFor(UUID customerId) {
        return jdbc.sql("""
                SELECT points
                FROM loyalty.customer_points
                WHERE customer_id = :customerId
                """)
                .param("customerId", customerId)
                .query(Long.class)
                .optional()
                .orElse(0L);
    }
}
