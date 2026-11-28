package com.satya.kafka.orders.consumer;

import com.satya.kafka.orders.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    @KafkaListener(
            topics = "${app.kafka.topic.orders-created}",
            groupId = "notification-group"
    )
    public void onOrderCreated(
            OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[Notification Group] Sending confirmation to {} for {} from {} | partition={}, offset={}",
                event.customerName(),
                event.item(),
                event.restaurantName(),
                partition,
                offset);
    }
}
