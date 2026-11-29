package com.satya.kafka.orders.service;

import com.satya.kafka.orders.entity.OrderEntity;
import com.satya.kafka.orders.entity.OutboxEventEntity;
import com.satya.kafka.orders.model.CreateOrderRequest;
import com.satya.kafka.orders.model.OrderEvent;
import com.satya.kafka.orders.repository.OrderRepository;
import com.satya.kafka.orders.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final String ordersCreatedTopic;

    public OrderService(
            OrderRepository orderRepository,
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topic.orders-created}") String ordersCreatedTopic) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.ordersCreatedTopic = ordersCreatedTopic;
    }

    @Transactional
    public OrderEvent createOrder(CreateOrderRequest request) {
        var now = Instant.now();
        var orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8);

        var order = new OrderEntity(
                orderId,
                request.customerName(),
                request.restaurantName(),
                request.item(),
                request.amount(),
                "CREATED",
                now
        );
        orderRepository.save(order);

        var event = new OrderEvent(
                orderId,
                request.customerName(),
                request.restaurantName(),
                request.item(),
                request.amount(),
                "CREATED",
                now
        );
        saveOutboxEvent(event, now);
        log.info("[OrderService] Saved order + PENDING outbox event atomically for orderId={}", orderId);
        return event;
    }

    @Transactional
    public OrderEvent updateOrderStatus(String orderId, String status) {
        var now = Instant.now();
        var normalizedStatus = status.toUpperCase();

        var existingOrder = orderRepository.findById(orderId).orElse(null);
        OrderEvent event;
        if (existingOrder != null) {
            existingOrder.setStatus(normalizedStatus);
            orderRepository.save(existingOrder);
            event = new OrderEvent(
                    orderId,
                    existingOrder.getCustomerName(),
                    existingOrder.getRestaurantName(),
                    existingOrder.getItem(),
                    existingOrder.getAmount(),
                    normalizedStatus,
                    now
            );
        } else {
            event = new OrderEvent(
                    orderId,
                    "Existing Customer",
                    "Existing Restaurant",
                    "Order Update",
                    BigDecimal.ZERO,
                    normalizedStatus,
                    now
            );
        }

        saveOutboxEvent(event, now);
        log.info("[OrderService] Saved status={} + PENDING outbox event for orderId={}", normalizedStatus, orderId);
        return event;
    }

    public List<OutboxEventEntity> getOutboxEvents() {
        return outboxEventRepository.findAll();
    }

    private void saveOutboxEvent(OrderEvent event, Instant now) {
        String payload = objectMapper.writeValueAsString(event);
        outboxEventRepository.save(new OutboxEventEntity(event.orderId(), ordersCreatedTopic, payload, now));
    }
}
