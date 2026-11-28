package com.satya.kafka.orders.controller;

import com.satya.kafka.orders.model.CreateOrderRequest;
import com.satya.kafka.orders.model.OrderEvent;
import com.satya.kafka.orders.producer.OrderProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping
    public ResponseEntity<OrderEvent> createOrder(@RequestBody CreateOrderRequest request) {
        var event = new OrderEvent(
                "ORD-" + UUID.randomUUID().toString().substring(0, 8),
                request.customerName(),
                request.restaurantName(),
                request.item(),
                request.amount(),
                "CREATED",
                Instant.now()
        );
        orderProducer.publishOrderEvent(event);
        return ResponseEntity.accepted().body(event);
    }

    @PostMapping("/{orderId}/status")
    public ResponseEntity<OrderEvent> updateOrderStatus(
            @PathVariable String orderId,
            @RequestParam String status) {
        var event = new OrderEvent(
                orderId,
                "Existing Customer",
                "Existing Restaurant",
                "Order Update",
                BigDecimal.ZERO,
                status.toUpperCase(),
                Instant.now()
        );
        orderProducer.publishOrderEvent(event);
        return ResponseEntity.accepted().body(event);
    }
}
