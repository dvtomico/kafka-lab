package com.kafkalab.orders.application;

import com.kafkalab.orders.application.port.EventPublisher;
import com.kafkalab.orders.application.port.OutboxStore;

public final class DispatchOutbox {
    private final OutboxStore outbox;
    private final EventPublisher publisher;

    public DispatchOutbox(OutboxStore outbox, EventPublisher publisher) {
        this.outbox = outbox;
        this.publisher = publisher;
    }

    public void dispatchNext() {
        outbox.lockNextPending().ifPresent(event -> {
            publisher.publish(event);
            outbox.markPublished(event.eventId());
        });
    }
}
