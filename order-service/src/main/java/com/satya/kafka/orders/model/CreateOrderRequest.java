package com.satya.kafka.orders.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.math.BigDecimal;

@Schema(description = "Request payload to create a new food order")
public record CreateOrderRequest(
        @Schema(description = "Customer full name", example = "Satya Prakash")
        String customerName,
        @Schema(description = "Restaurant name", example = "Biryani House")
        String restaurantName,
        @Schema(description = "Ordered item name", example = "Chicken Biryani")
        String item,
        @Schema(description = "Order total amount in INR", example = "349.00")
        BigDecimal amount
) {
}
