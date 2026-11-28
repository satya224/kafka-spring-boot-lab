# Apache Kafka with Java 25 & Spring Boot 4.2 — Microservices Lab

A hands-on, multi-service learning repository for mastering **Apache Kafka** (KRaft mode) with **Java 25** and **Spring Boot 4.2**.

## Architecture (3 Decoupled Microservices)

- **`order-service/` (Port `8080`)** — **Producer** microservice exposing REST endpoints (`POST /api/orders`, `POST /api/orders/{orderId}/status`) and publishing keyed `OrderEvent` records to `orders.created`.
- **`notification-service/` (Port `8081`)** — **Consumer** microservice in `notification-group` (supports running multiple instances via `SERVER_PORT=8082` to demonstrate partition load balancing).
- **`analytics-service/` (Port `8083`)** — **Consumer** microservice in `analytics-group` (demonstrates independent Pub/Sub consumption across consumer groups).
- **`compose.yml`** — Apache Kafka (KRaft mode, no Zookeeper) + **Kafka UI** (`http://localhost:8085`).

## Documentation & Revision
- **[Kafka Learning Roadmap](docs/LEARNING_ROADMAP.md)** — Module-by-module progress checklist (`[x]` completed vs `[ ]` upcoming).
- **[Kafka Visual Architecture & Diagrams](docs/KAFKA_ARCHITECTURE.md)** — Mermaid diagrams (rendered natively by GitHub) explaining the Zomato/Order-System flow, partitions, consumer groups, and Dead Letter Topics.
- **[Kafka Revision & Interview Guide](docs/KAFKA_REVISION_GUIDE.md)** — Complete quick-reference notes covering core concepts, Spring Kafka annotations, delivery guarantees, CLI commands, and interview Q&A.

## Quick Start

```bash
# 1. Start Kafka (KRaft) + Kafka UI
docker compose up -d

# 2. Terminal 1 — Start Order Producer (Port 8080)
cd order-service && JAVA_HOME=/opt/homebrew/opt/openjdk@25/libexec/openjdk.jdk/Contents/Home ./mvnw spring-boot:run

# 3. Terminal 2 — Start Notification Consumer (Port 8081)
cd notification-service && JAVA_HOME=/opt/homebrew/opt/openjdk@25/libexec/openjdk.jdk/Contents/Home ./mvnw spring-boot:run

# 4. Terminal 3 — Start Analytics Consumer (Port 8083)
cd analytics-service && JAVA_HOME=/opt/homebrew/opt/openjdk@25/libexec/openjdk.jdk/Contents/Home ./mvnw spring-boot:run
```

### Test via Swagger UI or curl

Open **Swagger UI** at **`http://localhost:8080/swagger-ui.html`** to test `POST /api/orders` and `POST /api/orders/{orderId}/status` directly from the browser, or use `curl`:

```bash
# Create an order (returns an orderId like ORD-1a2b3c4d)
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Satya","restaurantName":"Biryani House","item":"Chicken Biryani","amount":349.00}'

# Send status updates for the same orderId — notice they always land on the SAME partition!
curl -X POST "http://localhost:8080/api/orders/ORD-1a2b3c4d/status?status=PREPARING"
curl -X POST "http://localhost:8080/api/orders/ORD-1a2b3c4d/status?status=DELIVERED"
```

### Test Retries & Dead Letter Topic (Module 3)
Send an order whose `item` contains `FAIL` (e.g. `"item": "FAIL Pizza"`) from Swagger UI or `curl`:
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Satya","restaurantName":"Pizza Hub","item":"FAIL Pizza","amount":299.00}'
```
Watch `notification-service` retry on `orders.created-retry-2000` (2s) and `orders.created-retry-4000` (4s), then route the failed event to `orders.created-dlt` (`@DltHandler`).

### Test Idempotent Consumer & Manual Ack (Module 4)
Send the **same** `orderId` and `status` twice (e.g. `POST /api/orders/ORD-1a2b3c4d/status?status=PREPARING` twice from Swagger UI). `analytics-service` uses `enable-auto-commit: false`, `AckMode.MANUAL_IMMEDIATE`, and `orderId:status` deduplication—so the 2nd identical event logs `[DUPLICATE SKIPPED]` and is not double-counted.

### Test Consumer Group Scaling (Optional)
Run a 2nd `notification-service` instance on port `8082`:
```bash
cd notification-service && SERVER_PORT=8082 JAVA_HOME=/opt/homebrew/opt/openjdk@25/libexec/openjdk.jdk/Contents/Home ./mvnw spring-boot:run
```

Open **Kafka UI** at `http://localhost:8085` to inspect `orders.created`, partitions, offsets, and consumer groups.
