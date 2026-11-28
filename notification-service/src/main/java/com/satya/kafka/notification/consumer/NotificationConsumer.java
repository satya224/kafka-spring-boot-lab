package com.satya.kafka.notification.consumer;

import com.satya.kafka.notification.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    private final String instancePort;

    public NotificationConsumer(@Value("${server.port:8081}") String instancePort) {
        this.instancePort = instancePort;
    }

    @KafkaListener(
            topics = "${app.kafka.topic.orders-created}",
            groupId = "notification-group"
    )
    public void onOrderEvent(
            OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[NotificationService:{}] orderId={}, status={}, customer={}, item={} | partition={}, offset={}",
                instancePort,
                key,
                event.status(),
                event.customerName(),
                event.item(),
                partition,
                offset);
    }
}
