# Apache Kafka with Java 21 & Spring Boot — Hands-On Lab

A hands-on learning repository for mastering **Apache Kafka** (KRaft mode) with **Java 21** and **Spring Boot**.

## Documentation & Revision
- **[Kafka Visual Architecture & Diagrams](docs/KAFKA_ARCHITECTURE.md)** — Mermaid diagrams (rendered natively by GitHub) explaining the Zomato/Order-System flow, partitions, consumer groups, and Dead Letter Topics.
- **[Kafka Revision & Interview Guide](docs/KAFKA_REVISION_GUIDE.md)** — Complete quick-reference notes covering core concepts, Spring Kafka annotations, delivery guarantees, CLI commands, and interview Q&A.

## Planned & Completed Hands-On Modules
1. **Local Kafka Infrastructure (`compose.yml`)** — Docker Compose with Apache Kafka (KRaft mode, no Zookeeper) + Kafka UI (`http://localhost:8085`).
2. **Module 1 — Order Event Service (`order-event-service/`)** — Java 25 + Spring Boot 4.2.0 REST API publishing JSON events via `KafkaTemplate` and consuming across two independent consumer groups (`notification-group` & `analytics-group`).
3. **Module 2 (Next)** — Keys, Partitions & Consumer Group scaling.
4. **Module 3 (Next)** — Retries & Dead Letter Topics (`@RetryableTopic` and `@DltHandler`).

## Quick Start (Module 1)

```bash
# 1. Start Kafka (KRaft) + Kafka UI
docker compose up -d

# 2. Run the Spring Boot service (using Java 25)
cd order-event-service
JAVA_HOME=/opt/homebrew/opt/openjdk@25/libexec/openjdk.jdk/Contents/Home ./mvnw spring-boot:run

# 3. Publish a test order event
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Satya","restaurantName":"Biryani House","item":"Chicken Biryani","amount":349.00}'
```

Open **Kafka UI** at `http://localhost:8085` to inspect the `orders.created` topic, its 3 partitions, offsets, and consumer groups.
