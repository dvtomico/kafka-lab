package com.kafkalab.loyalty.application;

import com.kafkalab.loyalty.application.port.LoyaltyStore;
import com.kafkalab.loyalty.domain.LoyaltyPoints;

import java.util.UUID;

public final class ApplyOrderCreated {
    private final LoyaltyStore store;

    public ApplyOrderCreated(LoyaltyStore store) {
        this.store = store;
    }

    public void execute(UUID eventId, UUID customerId, long totalCents) {
        long points = LoyaltyPoints.earnedFor(totalCents);
        if (store.recordEvent(eventId)) {
            store.addPoints(customerId, points);
        }
    }
}
