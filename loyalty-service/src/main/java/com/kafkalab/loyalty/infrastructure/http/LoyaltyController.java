package com.kafkalab.loyalty.infrastructure.http;

import com.kafkalab.loyalty.application.GetPoints;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
class LoyaltyController {
    private final GetPoints getPoints;

    LoyaltyController(GetPoints getPoints) {
        this.getPoints = getPoints;
    }

    @GetMapping("/customers/{customerId}/points")
    CustomerPoints get(@PathVariable UUID customerId) {
        return new CustomerPoints(customerId, getPoints.execute(customerId));
    }

    record CustomerPoints(UUID customerId, long points) {
    }
}
