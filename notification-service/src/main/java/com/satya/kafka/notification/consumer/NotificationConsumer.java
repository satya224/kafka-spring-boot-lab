package com.satya.kafka.notification.consumer;

import com.satya.kafka.notification.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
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

    @RetryableTopic(
            attempts = "3",
            backOff = @BackOff(delay = 2000, multiplier = 2.0)
    )
    @KafkaListener(
            topics = "${app.kafka.topic.orders-created}",
            groupId = "notification-group"
    )
    public void onOrderEvent(
            OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        if (event.item() != null && event.item().toUpperCase().contains("FAIL")) {
            log.warn("[NotificationService:{}] Simulated failure for orderId={}, item={} on topic={}, partition={}, offset={}",
                    instancePort, key, event.item(), topic, partition, offset);
            throw new IllegalArgumentException("Simulated notification failure for item: " + event.item());
        }

        log.info("[NotificationService:{}] orderId={}, status={}, customer={}, item={} | topic={}, partition={}, offset={}",
                instancePort,
                key,
                event.status(),
                event.customerName(),
                event.item(),
                topic,
                partition,
                offset);
    }

    @DltHandler
    public void handleDlt(
            OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.EXCEPTION_MESSAGE) String errorMessage) {
        log.error("[NotificationService:{}][DLT] Routed failed event to Dead Letter Topic! orderId={}, item={}, topic={}, reason={}",
                instancePort, key, event.item(), topic, errorMessage);
    }
}
