package com.kafkalab.orders.infrastructure;

import com.kafkalab.events.OrderEvents;
import com.kafkalab.orders.application.CreateOrder;
import com.kafkalab.orders.application.DispatchOutbox;
import com.kafkalab.orders.application.port.EventPublisher;
import com.kafkalab.orders.application.port.OrderWriter;
import com.kafkalab.orders.application.port.OutboxStore;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
class OrdersConfiguration {
    @Bean
    CreateOrder createOrder(OrderWriter orderWriter) {
        return new CreateOrder(orderWriter);
    }

    @Bean
    DispatchOutbox dispatchOutbox(OutboxStore outbox, EventPublisher publisher) {
        return new DispatchOutbox(outbox, publisher);
    }

    @Bean
    NewTopic ordersCreatedTopic() {
        return TopicBuilder.name(OrderEvents.TOPIC)
                .partitions(1)
                .replicas(1)
                .build();
    }
}
