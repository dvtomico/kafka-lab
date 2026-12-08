package com.kafkalab.orders.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record Order(UUID id, UUID customerId, long totalCents, Instant createdAt) {
    public Order {
        Objects.requireNonNull(id);
        Objects.requireNonNull(customerId);
        Objects.requireNonNull(createdAt);
        if (totalCents <= 0) {
            throw new IllegalArgumentException("The order total must be positive");
        }
    }
}
