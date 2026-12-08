package com.kafkalab.orders.infrastructure.http;

import com.kafkalab.orders.application.CreateOrder;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
class OrdersController {
    private final CreateOrder createOrder;

    OrdersController(CreateOrder createOrder) {
        this.createOrder = createOrder;
    }

    @PostMapping("/orders")
    @ResponseStatus(HttpStatus.CREATED)
    OrderCreatedResponse create(@Valid @RequestBody CreateOrderRequest request) {
        return new OrderCreatedResponse(createOrder.execute(request.customerId(), request.totalCents()));
    }

    record CreateOrderRequest(@NotNull UUID customerId, @NotNull @Positive Long totalCents) {
    }

    record OrderCreatedResponse(UUID orderId) {
    }
}
