package com.kafkalab.loyalty.domain;

public final class LoyaltyPoints {
    private LoyaltyPoints() {
    }

    public static long earnedFor(long totalCents) {
        if (totalCents <= 0) {
            throw new IllegalArgumentException("The order total must be positive");
        }
        return totalCents / 100;
    }
}
