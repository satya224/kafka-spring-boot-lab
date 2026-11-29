# Apache Kafka with Java 25 & Spring Boot 4.2 — Learning Roadmap

Track our hands-on progress from Kafka fundamentals to production-grade event-driven microservices.

---

## Phase 1: Core Foundations & Microservices

- [x] **Module 1 — Local Kafka Infrastructure (`compose.yml`)**
  - Apache Kafka in **KRaft mode** (no Zookeeper) + **Kafka UI** (`http://localhost:8085`)
- [x] **Module 2 — 3 Decoupled Microservices & Key-Based Ordering**
  - `order-service` (Producer, `:8080`, Swagger UI `/swagger-ui.html`)
  - `notification-service` (`notification-group`, `:8081`) & `analytics-service` (`analytics-group`, `:8083`)
  - Key-based partition routing (`orderId`) & decoupled JSON deserialization (`use.type.headers: false`)
- [x] **Module 3 — Non-Blocking Retries & Dead Letter Topic (DLT)**
  - `@RetryableTopic` (`orders.created-retry-2000`, `orders.created-retry-4000`) & `@DltHandler` (`orders.created-dlt`)
- [x] **Module 4 — Manual Offset Commit & Idempotent Consumer**
  - `enable-auto-commit: false`, `AckMode.MANUAL_IMMEDIATE`, `Acknowledgment.acknowledge()`, and `orderId:status` deduplication
- [x] **Module 5 — Automated Integration Testing (`@EmbeddedKafka`)**
  - End-to-end `@EmbeddedKafka` tests for Producer, Retry/DLT, and Idempotency across all 3 services

---

## Phase 2: Production Patterns & Advanced Kafka

- [x] **Module 6 — Consumer Group Scaling & Rebalancing**
  - `spring.kafka.listener.concurrency: 3` configured in `analytics-service` (3 threads in 1 JVM for 3 partitions)
  - `CooperativeStickyAssignor` configured in `notification-service` for incremental rebalancing across multiple instances (`8081` & `8082`)
- [x] **Module 7 — Transactional Outbox Pattern & Exactly-Once Semantics (EOS)**
  - `orders` + `outbox_events` tables (Spring Data JPA + H2) saved atomically in `@Transactional` `OrderService`
  - `@Scheduled` `OutboxRelay` publishing `PENDING` events to Kafka and marking `SENT` + `GET /api/orders/outbox`
- [ ] **Module 8 — Kafka Streams (Real-Time Stream Processing)**
  - Stateless & stateful transformations (`KStream`, `KTable`, windowed per-restaurant order/revenue aggregation)
- [ ] **Module 9 — Schema Registry (Avro / Protobuf)**
  - Enforcing strict contracts and backward/forward schema evolution across microservices
- [ ] **Module 10 — Observability & Lag-Based Auto-Scaling**
  - Micrometer/Prometheus consumer lag metrics and auto-scaling strategies (KEDA / AWS CloudWatch)

---

> **Quick Links:** [Visual Architecture Diagrams](KAFKA_ARCHITECTURE.md) | [Revision & Interview Guide](KAFKA_REVISION_GUIDE.md)
