package com.satya.kafka.orders.controller;

import com.satya.kafka.orders.model.CreateOrderRequest;
import com.satya.kafka.orders.model.OrderEvent;
import com.satya.kafka.orders.producer.OrderProducer;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
@Tag(name = "Orders", description = "Publish order creation and status update events to Kafka")
public class OrderController {

    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping
    @Operation(
            summary = "Create a new order",
            description = "Generates an orderId, creates an OrderEvent with status CREATED, and publishes it to Kafka using orderId as the partition key."
    )
    @ApiResponse(responseCode = "202", description = "Order event accepted and queued for Kafka publishing")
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
        log.info("API POST /api/orders -> orderId={}, customer={}, item={}",
                event.orderId(), event.customerName(), event.item());
        orderProducer.publishOrderEvent(event);
        return ResponseEntity.accepted().body(event);
    }

    @PostMapping("/{orderId}/status")
    @Operation(
            summary = "Publish an order status update",
            description = "Publishes a status update (e.g. PREPARING, OUT_FOR_DELIVERY, DELIVERED) using the same orderId key so Kafka routes it to the exact same partition."
    )
    @ApiResponse(responseCode = "202", description = "Order status event accepted and queued for Kafka publishing")
    public ResponseEntity<OrderEvent> updateOrderStatus(
            @Parameter(description = "Existing order ID", example = "ORD-1a2b3c4d")
            @PathVariable String orderId,
            @Parameter(description = "New order status", example = "PREPARING")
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
        log.info("API POST /api/orders/{}/status -> status={}", orderId, event.status());
        orderProducer.publishOrderEvent(event);
        return ResponseEntity.accepted().body(event);
    }
}
