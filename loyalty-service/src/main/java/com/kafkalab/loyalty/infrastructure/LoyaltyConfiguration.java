package com.kafkalab.loyalty.infrastructure;

import com.kafkalab.loyalty.application.ApplyOrderCreated;
import com.kafkalab.loyalty.application.GetPoints;
import com.kafkalab.loyalty.application.port.LoyaltyStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

@Configuration(proxyBeanMethods = false)
class LoyaltyConfiguration {
    private static final Logger log = LoggerFactory.getLogger(LoyaltyConfiguration.class);

    @Bean
    ApplyOrderCreated applyOrderCreated(LoyaltyStore store) {
        return new ApplyOrderCreated(store);
    }

    @Bean
    GetPoints getPoints(LoyaltyStore store) {
        return new GetPoints(store);
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler() {
        var handler = new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(Map.of(), true);
        handler.setRetryListeners((record, exception, attempt) ->
                log.warn("Retrying Kafka record {}-{} at offset {} after failure {}",
                        record.topic(), record.partition(), record.offset(), attempt, exception));
        return handler;
    }
}
