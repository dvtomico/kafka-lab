package com.kafkalab.orders.application.port;

import java.util.Optional;
import java.util.UUID;

public interface OutboxStore {
    Optional<PendingEvent> lockNextPending();

    void markPublished(UUID eventId);

    record PendingEvent(UUID eventId, byte[] payload) {
    }
}
