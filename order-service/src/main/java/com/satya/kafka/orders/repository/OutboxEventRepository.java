package com.satya.kafka.orders.repository;

import com.satya.kafka.orders.entity.OutboxEventEntity;
import com.satya.kafka.orders.entity.OutboxEventEntity.OutboxStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, Long> {
    List<OutboxEventEntity> findTop20ByStatusOrderByIdAsc(OutboxStatus status);
}
