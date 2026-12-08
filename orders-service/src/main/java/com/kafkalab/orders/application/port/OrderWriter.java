package com.kafkalab.orders.application.port;

import com.kafkalab.orders.domain.Order;

import java.util.UUID;

public interface OrderWriter {
    void saveWithOutbox(Order order, UUID eventId);
}
