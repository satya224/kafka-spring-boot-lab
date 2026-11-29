package com.satya.kafka.orders.controller;

import com.satya.kafka.orders.entity.OutboxEventEntity;
import com.satya.kafka.orders.model.CreateOrderRequest;
import com.satya.kafka.orders.model.OrderEvent;
import com.satya.kafka.orders.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/orders")
@Tag(name = "Orders", description = "Transactional Outbox order creation, status updates, and outbox inspection")
public class OrderController {

    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    @Operation(
            summary = "Create a new order (Transactional Outbox)",
            description = "Atomically saves the order and a PENDING outbox event in a single DB transaction; OutboxRelay publishes it to Kafka."
    )
    @ApiResponse(responseCode = "202", description = "Order and outbox event saved atomically")
    public ResponseEntity<OrderEvent> createOrder(@RequestBody CreateOrderRequest request) {
        log.info("API POST /api/orders -> customer={}, item={}", request.customerName(), request.item());
        var event = orderService.createOrder(request);
        return ResponseEntity.accepted().body(event);
    }

    @PostMapping("/{orderId}/status")
    @Operation(
            summary = "Publish an order status update (Transactional Outbox)",
            description = "Atomically updates the order status and writes a PENDING outbox event using orderId as the Kafka key."
    )
    @ApiResponse(responseCode = "202", description = "Order status and outbox event saved atomically")
    public ResponseEntity<OrderEvent> updateOrderStatus(
            @Parameter(description = "Existing order ID", example = "ORD-1a2b3c4d")
            @PathVariable String orderId,
            @Parameter(description = "New order status", example = "PREPARING")
            @RequestParam String status) {
        log.info("API POST /api/orders/{}/status -> status={}", orderId, status);
        var event = orderService.updateOrderStatus(orderId, status);
        return ResponseEntity.accepted().body(event);
    }

    @GetMapping("/outbox")
    @Operation(
            summary = "Inspect outbox_events table",
            description = "View all outbox events and their relay status (PENDING or SENT)."
    )
    public ResponseEntity<List<OutboxEventEntity>> getOutboxEvents() {
        return ResponseEntity.ok(orderService.getOutboxEvents());
    }
}
