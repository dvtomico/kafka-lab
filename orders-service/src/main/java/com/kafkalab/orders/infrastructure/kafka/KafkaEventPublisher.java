package com.kafkalab.orders.infrastructure.kafka;

import com.kafkalab.events.OrderEvents;
import com.kafkalab.orders.application.port.EventPublisher;
import com.kafkalab.orders.application.port.OutboxStore.PendingEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
class KafkaEventPublisher implements EventPublisher {
    private final KafkaTemplate<String, byte[]> kafka;

    KafkaEventPublisher(KafkaTemplate<String, byte[]> kafka) {
        this.kafka = kafka;
    }

    @Override
    public void publish(PendingEvent event) {
        try {
            kafka.send(OrderEvents.TOPIC, event.eventId().toString(), event.payload())
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Publishing interrupted for event " + event.eventId(), exception);
        } catch (ExecutionException | TimeoutException exception) {
            throw new IllegalStateException("Kafka did not acknowledge event " + event.eventId(), exception);
        }
    }
}
