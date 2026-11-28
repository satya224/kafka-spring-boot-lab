# Apache Kafka — Complete Revision & Interview Guide

A concise, practical reference for revising **Apache Kafka** with **Java & Spring Boot** before interviews or while building event-driven microservices.

---

## 1. Core Concepts (with Zomato / Order System Analogy)

| Concept | What It Is | Real-World Analogy (Order System) |
| :--- | :--- | :--- |
| **Producer** | Application that publishes events to Kafka (`KafkaTemplate`). | **Order Service** publishing an `OrderCreated` event when a user places an order. |
| **Topic** | Named stream/category of events. | Separate channels like `orders.created`, `payments.completed`, `delivery.updated`. |
| **Partition** | Ordered, immutable append-only log inside a topic. | Parallel checkout lanes. More partitions = higher throughput & parallelism. |
| **Message Key** | Optional identifier used to hash-route a message to a partition. | `key = "order-101"` guarantees `Placed -> Prepared -> Delivered` land in the **same partition** in order. |
| **Offset** | Sequential integer ID (`0, 1, 2...`) of a record within a partition. | Bookmark telling a consumer which record it read last so restarts don't lose data. |
| **Consumer** | Application reading events from topics (`@KafkaListener`). | **Notification Service** or **Analytics Service** reacting to orders. |
| **Consumer Group** | Logical group of consumer instances sharing work. | 3 Notification instances in `notification-group` split partitions; `analytics-group` gets its own full copy. |
| **Broker & KRaft** | Kafka server node. Modern Kafka uses **KRaft** (no Zookeeper). | The post office sorting hub managing topics, partitions, and replication. |
| **Dead Letter Topic (DLT)** | Fallback topic for messages that fail after all retries. | `orders.created-dlt` stores poison-pill events so healthy orders aren't blocked. |

---

## 2. How Kafka Guarantees Ordering & Scaling

1. **Ordering Guarantee:**
   - Kafka guarantees strict ordering **only within a single partition**, never across multiple partitions of a topic.
   - To preserve order for an entity (e.g., an `orderId` or `userId`), always pass it as the **record key**.
2. **Parallelism & Consumer Groups:**
   - Each partition in a topic can be consumed by **at most one consumer per consumer group** at any time.
   - If a topic has **3 partitions** and a group has **3 consumers**, each gets 1 partition.
   - If a group has **5 consumers** for **3 partitions**, **2 consumers sit idle**.
   - Adding a **new consumer group** gives that group an independent copy of every message (Pub/Sub).

---

## 3. Broker Internals, Replication & Durability

- **Replication Factor:** Number of broker copies of each partition (e.g., `RF = 3` in production).
- **Leader & Followers:** One broker is the **Partition Leader** (handles all reads/writes); others are **Followers** that replicate data.
- **ISR (In-Sync Replicas):** Followers that are fully caught up with the leader.
- **`acks` (Producer Acknowledgment):**
  - `acks=0`: Fire and forget (fastest, risk of data loss).
  - `acks=1`: Leader writes to its local log and acks (medium safety).
  - `acks=all` (`-1`): Leader + all ISR replicas write before acking (**safest**, standard in production).
- **KRaft Mode (Kafka 3.3+ / 4.x):** Replaced Apache Zookeeper with an internal Raft-based metadata quorum. Simpler deployment, faster controller failover, and single process to manage.

---

## 4. Delivery Semantics

1. **At-Most-Once:** Offset is committed *before* processing. If consumer crashes mid-processing, the message is lost (no duplicates).
2. **At-Least-Once (Default & Most Common):** Offset is committed *after* processing. If consumer crashes before committing, the message is redelivered. **Consumers should be idempotent** (e.g., check if `orderId` was already processed in DB).
3. **Exactly-Once (EOS):** Achieved using idempotent producers (`enable.idempotence=true`) + Kafka Transactions (`transactional.id`) for read-process-write pipelines within Kafka.

---

## 5. Spring Boot + Spring Kafka Cheat Sheet

### Key Producer API
```java
// Send with key (guarantees same key -> same partition)
kafkaTemplate.send("orders.created", order.orderId(), order);
```

### Key Consumer Annotation
```java
@KafkaListener(topics = "orders.created", groupId = "notification-group")
public void consume(OrderCreatedEvent event,
                    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                    @Header(KafkaHeaders.OFFSET) long offset) {
    // Handle event
}
```

### Non-Blocking Retries & Dead Letter Topic (DLT)
```java
@RetryableTopic(
    attempts = "3",
    backoff = @Backoff(delay = 2000, multiplier = 2.0)
)
@KafkaListener(topics = "orders.created", groupId = "notification-group")
public void consume(OrderCreatedEvent event) {
    // Throw exception -> auto-routes to retry topics, then DLT
}

@DltHandler
public void handleDlt(OrderCreatedEvent event,
                      @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    // Log, alert, or persist failed event for manual inspection
}
```

### Important `application.yml` Properties
```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
    consumer:
      group-id: notification-group
      auto-offset-reset: earliest # earliest = read from start if no committed offset; latest = only new messages
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "*"
```

---

## 6. Top Interview Questions & Crisp Answers

**Q1. Why is Kafka so fast?**
- **Sequential Disk I/O:** Append-only logs avoid random disk seeks.
- **Zero-Copy (`sendfile`):** Transfers data directly from OS page cache to network socket without copying into user-space memory.
- **Batching & Compression:** Producers batch records and compress (`lz4`, `snappy`, `zstd`) before sending.

**Q2. What happens during a Consumer Rebalance?**
- When a consumer joins, leaves, or crashes in a group, Kafka reassigns partitions among active consumers.
- Modern Kafka uses **Cooperative Sticky Assignor** (`CooperativeStickyAssignor`) to minimize "stop-the-world" pauses during rebalancing.

**Q3. `auto.offset.reset`: `earliest` vs `latest`?**
- Only applies when a consumer group has **no committed offset** yet (or its offset expired).
- `earliest`: Reads from offset `0` (beginning of partition).
- `latest`: Reads only new messages arriving after the consumer starts.

**Q4. How do you handle duplicate messages in Kafka?**
- Kafka's default is **at-least-once**, so duplicates can happen on retries/rebalances.
- Make consumers **idempotent** using a unique `eventId` / `orderId` stored in Redis or a DB unique constraint.

**Q5. How do you handle a poison-pill (unparseable/failing) message?**
- Use `ErrorHandlingDeserializer` for serialization errors so the consumer doesn't crash-loop.
- Use `@RetryableTopic` + `@DltHandler` (or `DefaultErrorHandler` with `DeadLetterPublishingRecoverer`) to move failing messages to a Dead Letter Topic.

**Q6. Kafka vs RabbitMQ — when to use which?**
- **Kafka:** High-throughput event streaming, event replay (retention), log aggregation, multiple independent consumer groups.
- **RabbitMQ:** Complex routing (exchanges/queues), per-message TTL/priority queues, traditional task queues where messages are deleted once acked.

**Q7. Blocking Retry (`DefaultErrorHandler`) vs Non-Blocking Retry (`@RetryableTopic`)?**
- **Blocking Retry (`DefaultErrorHandler`):** Retries in-memory on the same consumer thread before committing the offset, then sends to DLT. Best for **millisecond retries** or when **strict per-key ordering** cannot be broken (e.g., banking/wallet ledgers). Risk: pauses the partition during backoff.
- **Non-Blocking Retry (`@RetryableTopic` + `@DltHandler`):** Industry standard (used by Uber, Zomato, Netflix) for **seconds/minutes backoff** (e.g., downstream SMS/Payment API down). The consumer acts as an internal **producer** to forward failed records to `-retry-2000`, `-retry-4000`, and `-dlt` topics, and also **consumes** from those retry/DLT topics—keeping the main partition unblocked.

**Q8. What is the main trade-off of Non-Blocking Retry Topics?**
- **Per-key ordering can break during retries:** If `order-101 (CREATED)` fails and moves to `-retry-2000`, while `order-101 (PREPARING)` arrives on the main topic within those 2 seconds, `PREPARING` may be processed *before* `CREATED` succeeds on retry. Mitigate by checking entity state/version in the consumer or using Blocking Retry where strict order is mandatory.

**Q9. Why disable `enable-auto-commit` and use `AckMode.MANUAL_IMMEDIATE`?**
- Raw Kafka's `enable-auto-commit: true` commits offsets on a background timer (default 5s) regardless of whether processing succeeded—causing **data loss** if the app crashes mid-batch.
- **Production Standard:** Set `enable-auto-commit: false`, use `AckMode.MANUAL_IMMEDIATE` (for critical services) or `AckMode.BATCH` (for high-throughput logs), call `ack.acknowledge()` *after* DB/business logic succeeds, and always pair it with an **Idempotent Consumer** (e.g., `orderId:status` deduplication key in Redis/DB).

---

## 7. Quick CLI Reference (Docker Kafka)

```bash
# List topics
docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe a topic (partitions, leader, replicas, ISR)
docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders.created

# Check consumer group lag
docker exec -it kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group notification-group
```
