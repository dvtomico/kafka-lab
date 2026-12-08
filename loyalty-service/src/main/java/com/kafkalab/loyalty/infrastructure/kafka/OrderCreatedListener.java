package com.kafkalab.loyalty.infrastructure.kafka;

import com.kafkalab.events.OrderCreatedAvro;
import com.kafkalab.events.OrderCreatedV1;
import com.kafkalab.events.OrderEvents;
import com.kafkalab.loyalty.application.ApplyOrderCreated;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;


@Component
class OrderCreatedListener {
    private final ApplyOrderCreated applyOrderCreated;
    private final TransactionTemplate transactions;

    OrderCreatedListener(ApplyOrderCreated applyOrderCreated, TransactionTemplate transactions) {
        this.applyOrderCreated = applyOrderCreated;
        this.transactions = transactions;
    }

    @KafkaListener(topics = OrderEvents.TOPIC)
    void consume(ConsumerRecord<String, byte[]> record) {
        if (record.value() == null) {
            throw new IllegalArgumentException("An order event must have an Avro payload");
        }
        OrderCreatedV1 event = OrderCreatedAvro.decode(record.value());
        if (!event.getEventId().toString().equals(record.key())) {
            throw new IllegalArgumentException("The Kafka key must match the Avro eventId");
        }
        transactions.executeWithoutResult(status ->
                applyOrderCreated.execute(event.getEventId(), event.getCustomerId(), event.getTotalCents()));
    }
}
