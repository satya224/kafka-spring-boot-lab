package com.satya.kafka.orders.service;

import com.satya.kafka.orders.entity.OutboxEventEntity.OutboxStatus;
import com.satya.kafka.orders.model.OrderEvent;
import com.satya.kafka.orders.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public OutboxRelay(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, OrderEvent> kafkaTemplate,
            ObjectMapper objectMapper) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelay = 1000)
    @Transactional
    public void publishPendingEvents() {
        var pendingEvents = outboxEventRepository.findTop20ByStatusOrderByIdAsc(OutboxStatus.PENDING);
        for (var outbox : pendingEvents) {
            try {
                OrderEvent event = objectMapper.readValue(outbox.getPayload(), OrderEvent.class);
                var result = kafkaTemplate.send(outbox.getTopic(), outbox.getAggregateId(), event)
                        .get(5, TimeUnit.SECONDS);
                var metadata = result.getRecordMetadata();

                outbox.markSent(Instant.now());
                outboxEventRepository.save(outbox);

                log.info("[OutboxRelay] Relayed outboxId={}, orderId={}, status={} -> topic={}, partition={}, offset={}",
                        outbox.getId(), event.orderId(), event.status(),
                        metadata.topic(), metadata.partition(), metadata.offset());
            } catch (Exception ex) {
                log.error("[OutboxRelay] Failed to relay outboxId={}, will retry on next poll", outbox.getId(), ex);
                break;
            }
        }
    }
}
