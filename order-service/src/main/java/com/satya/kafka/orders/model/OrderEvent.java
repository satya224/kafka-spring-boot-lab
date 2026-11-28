package com.satya.kafka.orders.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.math.BigDecimal;
import java.time.Instant;

@Schema(description = "Order lifecycle event published to Kafka")
public record OrderEvent(
        @Schema(description = "Unique order identifier (used as Kafka partition key)", example = "ORD-1a2b3c4d")
        String orderId,
        @Schema(description = "Customer full name", example = "Satya Prakash")
        String customerName,
        @Schema(description = "Restaurant name", example = "Biryani House")
        String restaurantName,
        @Schema(description = "Ordered item name", example = "Chicken Biryani")
        String item,
        @Schema(description = "Order total amount in INR", example = "349.00")
        BigDecimal amount,
        @Schema(description = "Order status (CREATED, PREPARING, OUT_FOR_DELIVERY, DELIVERED)", example = "CREATED")
        String status,
        @Schema(description = "Event creation timestamp (UTC)")
        Instant createdAt
) {
}
