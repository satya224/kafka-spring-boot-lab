package com.satya.kafka.orders.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI orderServiceOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("Order Service — Kafka Producer API")
                        .description("Publishes keyed OrderEvent messages to Apache Kafka (orders.created) for downstream Notification and Analytics microservices.")
                        .version("v1.0"));
    }
}
