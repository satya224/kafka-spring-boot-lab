package com.satya.kafka.notification.model;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderEvent(
        String orderId,
        String customerName,
        String restaurantName,
        String item,
        BigDecimal amount,
        String status,
        Instant createdAt
) {
}
