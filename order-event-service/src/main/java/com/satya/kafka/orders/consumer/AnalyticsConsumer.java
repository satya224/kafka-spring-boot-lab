package com.satya.kafka.orders.consumer;

import com.satya.kafka.orders.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class AnalyticsConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsConsumer.class);

    @KafkaListener(
            topics = "${app.kafka.topic.orders-created}",
            groupId = "analytics-group"
    )
    public void trackOrder(
            OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[Analytics Group] Recorded orderId={}, amount={} | partition={}, offset={}",
                event.orderId(),
                event.amount(),
                partition,
                offset);
    }
}
