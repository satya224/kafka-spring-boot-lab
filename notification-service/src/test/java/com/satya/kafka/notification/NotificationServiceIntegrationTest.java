package com.satya.kafka.notification;

import com.satya.kafka.notification.consumer.NotificationConsumer;
import com.satya.kafka.notification.model.OrderEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.math.BigDecimal;
import java.time.Instant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 3, topics = {
        "orders.created",
        "orders.created-retry-2000",
        "orders.created-retry-4000",
        "orders.created-dlt"
})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
class NotificationServiceIntegrationTest {

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @MockitoSpyBean
    private NotificationConsumer notificationConsumer;

    @Test
    void shouldRetryFailedOrderAndRouteToDlt() {
        var failingEvent = new OrderEvent(
                "ORD-FAIL-1",
                "Satya Prakash",
                "Pizza Hub",
                "FAIL Pizza",
                new BigDecimal("299.00"),
                "CREATED",
                Instant.now()
        );

        kafkaTemplate.send("orders.created", failingEvent.orderId(), failingEvent);

        // Attempt 1 (main) + Attempt 2 (retry-2000) + Attempt 3 (retry-4000) = 3 invocations
        verify(notificationConsumer, timeout(20000).times(3))
                .onOrderEvent(eq(failingEvent), eq("ORD-FAIL-1"), any(), any(Integer.class), any(Long.class));

        // After 3 failed attempts, @DltHandler receives the event
        verify(notificationConsumer, timeout(20000).times(1))
                .handleDlt(eq(failingEvent), eq("ORD-FAIL-1"), eq("orders.created-dlt"), any());
    }
}
