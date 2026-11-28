package com.satya.kafka.orders.producer;

import com.satya.kafka.orders.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final String ordersCreatedTopic;

    public OrderProducer(
            KafkaTemplate<String, OrderEvent> kafkaTemplate,
            @Value("${app.kafka.topic.orders-created}") String ordersCreatedTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.ordersCreatedTopic = ordersCreatedTopic;
    }

    public void publishOrderEvent(OrderEvent event) {
        kafkaTemplate.send(ordersCreatedTopic, event.orderId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish orderId={}, status={}", event.orderId(), event.status(), ex);
                        return;
                    }
                    var metadata = result.getRecordMetadata();
                    log.info("[OrderProducer] Published orderId={}, status={} -> topic={}, partition={}, offset={}",
                            event.orderId(),
                            event.status(),
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset());
                });
    }
}
