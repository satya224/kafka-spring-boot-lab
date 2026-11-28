# Apache Kafka with Java 21 & Spring Boot — Hands-On Lab

A hands-on learning repository for mastering **Apache Kafka** (KRaft mode) with **Java 21** and **Spring Boot**.

## Documentation & Revision
- **[Kafka Visual Architecture & Diagrams](docs/KAFKA_ARCHITECTURE.md)** — Mermaid diagrams (rendered natively by GitHub) explaining the Zomato/Order-System flow, partitions, consumer groups, and Dead Letter Topics.
- **[Kafka Revision & Interview Guide](docs/KAFKA_REVISION_GUIDE.md)** — Complete quick-reference notes covering core concepts, Spring Kafka annotations, delivery guarantees, CLI commands, and interview Q&A.

## Planned Hands-On Modules
1. **Local Kafka Infrastructure** — Docker Compose with Apache Kafka (KRaft mode, no Zookeeper) + Kafka UI.
2. **Producer & Consumer Basics** — Spring Boot REST API publishing JSON events via `KafkaTemplate` and consuming via `@KafkaListener`.
3. **Keys, Partitions & Consumer Groups** — Key-based ordering and horizontal scaling across partitions.
4. **Retries & Dead Letter Topics (DLT)** — Resilient error handling using `@RetryableTopic` and `@DltHandler`.
