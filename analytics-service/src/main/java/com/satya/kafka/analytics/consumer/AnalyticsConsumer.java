package com.satya.kafka.analytics.consumer;

import com.satya.kafka.analytics.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class AnalyticsConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsConsumer.class);

    private final AtomicInteger processedCount = new AtomicInteger(0);
    // In production, store idempotency keys in Redis (SETNX) or a DB unique constraint
    private final Set<String> processedEventKeys = ConcurrentHashMap.newKeySet();

    @KafkaListener(
            topics = "${app.kafka.topic.orders-created}",
            groupId = "analytics-group"
    )
    public void trackOrder(
            OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment ack) {

        String idempotencyKey = event.orderId() + ":" + event.status();
        if (!processedEventKeys.add(idempotencyKey)) {
            log.warn("[AnalyticsService][DUPLICATE SKIPPED] idempotencyKey={} already processed | partition={}, offset={}",
                    idempotencyKey, partition, offset);
            ack.acknowledge();
            return;
        }

        int total = processedCount.incrementAndGet();
        log.info("[AnalyticsService] totalEvents={}, orderId={}, status={}, amount={} | partition={}, offset={}",
                total,
                key,
                event.status(),
                event.amount(),
                partition,
                offset);

        // Commit offset only after business logic succeeds
        ack.acknowledge();
    }

    public int getProcessedCount() {
        return processedCount.get();
    }
}
