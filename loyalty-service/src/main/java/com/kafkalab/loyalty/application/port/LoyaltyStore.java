package com.kafkalab.loyalty.application.port;

import java.util.UUID;

public interface LoyaltyStore {
    boolean recordEvent(UUID eventId);

    void addPoints(UUID customerId, long points);

    long pointsFor(UUID customerId);
}
