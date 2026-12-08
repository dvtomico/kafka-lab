package com.kafkalab.loyalty;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class LoyaltyApplication {
    public static void main(String[] args) {
        new SpringApplicationBuilder(LoyaltyApplication.class)
                .properties("spring.config.name=loyalty")
                .run(args);
    }
}
