package com.kafkalab.orders.application;

import com.kafkalab.orders.application.port.OrderWriter;
import com.kafkalab.orders.domain.Order;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

public final class CreateOrder {
    private final OrderWriter orderWriter;

    public CreateOrder(OrderWriter orderWriter) {
        this.orderWriter = orderWriter;
    }

    public UUID execute(UUID customerId, long totalCents) {
        var order = new Order(UUID.randomUUID(), customerId, totalCents,
                Instant.now().truncatedTo(ChronoUnit.MILLIS));
        orderWriter.saveWithOutbox(order, UUID.randomUUID());
        return order.id();
    }
}
