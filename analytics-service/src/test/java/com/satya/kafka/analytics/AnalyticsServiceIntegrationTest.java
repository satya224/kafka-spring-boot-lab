package com.satya.kafka.analytics;

import com.satya.kafka.analytics.consumer.AnalyticsConsumer;
import com.satya.kafka.analytics.model.OrderEvent;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 3, topics = "orders.created")
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer",
        "spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JacksonJsonSerializer"
})
class AnalyticsServiceIntegrationTest {

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @MockitoSpyBean
    private AnalyticsConsumer analyticsConsumer;

    @Test
    void shouldSkipDuplicateOrderEventWithSameOrderIdAndStatus() {
        var preparingEvent = new OrderEvent(
                "ORD-IDEMP-1",
                "Satya Prakash",
                "Biryani House",
                "Chicken Biryani",
                new BigDecimal("349.00"),
                "PREPARING",
                Instant.now()
        );
        var deliveredEvent = new OrderEvent(
                "ORD-IDEMP-1",
                "Satya Prakash",
                "Biryani House",
                "Chicken Biryani",
                new BigDecimal("349.00"),
                "DELIVERED",
                Instant.now()
        );

        // Send PREPARING twice (duplicate) + DELIVERED once (distinct status)
        kafkaTemplate.send("orders.created", preparingEvent.orderId(), preparingEvent);
        kafkaTemplate.send("orders.created", preparingEvent.orderId(), preparingEvent);
        kafkaTemplate.send("orders.created", deliveredEvent.orderId(), deliveredEvent);

        // All 3 messages are delivered to trackOrder()
        verify(analyticsConsumer, timeout(10000).times(3))
                .trackOrder(any(OrderEvent.class), eq("ORD-IDEMP-1"), any(Integer.class), any(Long.class), any());

        // Only 2 unique (orderId:status) events are counted; the duplicate PREPARING is skipped
        assertThat(analyticsConsumer.getProcessedCount()).isEqualTo(2);
    }
}
