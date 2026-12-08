package com.kafkalab.loyalty.application;

import com.kafkalab.loyalty.application.port.LoyaltyStore;

import java.util.UUID;

public final class GetPoints {
    private final LoyaltyStore store;

    public GetPoints(LoyaltyStore store) {
        this.store = store;
    }

    public long execute(UUID customerId) {
        return store.pointsFor(customerId);
    }
}
