package com.satya.kafka.orders.model;

import java.math.BigDecimal;

public record CreateOrderRequest(
        String customerName,
        String restaurantName,
        String item,
        BigDecimal amount
) {
}
