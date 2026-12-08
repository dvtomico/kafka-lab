package com.kafkalab.orders.application.port;

import com.kafkalab.orders.application.port.OutboxStore.PendingEvent;

public interface EventPublisher {
    void publish(PendingEvent event);
}
