# Apache Kafka Architecture & Visual Diagrams

> All diagrams below use **Mermaid** and render natively on GitHub.

---

## 1. Current Project Architecture (3 Microservices)

This diagram reflects the exact microservices running in this repository (`order-service`, `notification-service`, and `analytics-service`):

```mermaid
flowchart LR
    User["User / Browser<br/>Swagger UI (:8080/swagger-ui.html)"] -->|"POST /api/orders<br/>POST /api/orders/{orderId}/status"| OS["order-service (:8080)<br/><b>PRODUCER</b><br/>(KafkaTemplate)"]

    OS -->|"Key: orderId<br/>Value: OrderEvent (JSON)"| Topic

    subgraph Docker["Docker Compose (KRaft Mode - No Zookeeper)"]
        subgraph Broker["Apache Kafka Broker (:9092)"]
            subgraph Topic["Topic: orders.created (3 Partitions)"]
                P0["Partition 0"]
                P1["Partition 1"]
                P2["Partition 2"]
            end
        end
        UI["Kafka UI (:8085)"] -.->|"Inspects Topics,<br/>Offsets & Groups"| Broker
    end

    P0 -->|"notification-group"| NS["notification-service (:8081)<br/><b>CONSUMER 1</b><br/>(@KafkaListener)"]
    P1 -->|"notification-group"| NS
    P2 -->|"notification-group"| NS

    P0 -->|"analytics-group"| AS["analytics-service (:8083)<br/><b>CONSUMER 2</b><br/>(@KafkaListener)"]
    P1 -->|"analytics-group"| AS
    P2 -->|"analytics-group"| AS

    style OS fill:#1e40af,color:#fff,stroke:#1e3a8a
    style NS fill:#15803d,color:#fff,stroke:#14532d
    style AS fill:#7e22ce,color:#fff,stroke:#581c87
```

| Service | Port | Role | Kafka Group / Topic |
| :--- | :---: | :--- | :--- |
| **`order-service`** | `8080` | **Producer** (`KafkaTemplate`) | Publishes to `orders.created` (key = `orderId`) |
| **`notification-service`** | `8081` | **Consumer** (`@KafkaListener`) | `notification-group` ← `orders.created` |
| **`analytics-service`** | `8083` | **Consumer** (`@KafkaListener`) | `analytics-group` ← `orders.created` |

---

## 2. Conceptual Order Event Flow (Zomato / Swiggy Analogy)

Instead of the Order Service calling every downstream service synchronously over REST, it publishes an event to Kafka. Downstream services consume events independently at their own pace.

```mermaid
flowchart LR
    Client["Client App (Place Order)"] -->|POST /api/orders| OrderSvc["Order Service (Producer)"]
    OrderSvc -->|"KafkaTemplate.send('orders.created', orderId, event)"| Topic

    subgraph Broker["Kafka Broker (KRaft Mode - No Zookeeper)"]
        subgraph Topic["Topic: orders.created"]
            P0["Partition 0 (Offsets: 0, 1, 2...)"]
            P1["Partition 1 (Offsets: 0, 1, 2...)"]
            P2["Partition 2 (Offsets: 0, 1, 2...)"]
        end
        DLT["Topic: orders.created-dlt (Dead Letter Topic)"]
    end

    subgraph CG1["Consumer Group: notification-group (Load Balanced)"]
        N1["Notification Instance 1"]
        N2["Notification Instance 2"]
        N3["Notification Instance 3"]
    end

    subgraph CG2["Consumer Group: analytics-group (Independent Copy)"]
        A1["Analytics Instance 1"]
    end

    P0 --> N1
    P1 --> N2
    P2 --> N3

    P0 --> A1
    P1 --> A1
    P2 --> A1

    N1 -.->|"Fails after retries (@RetryableTopic)"| DLT
```

---

## 3. How Keys Guarantee Ordering Across Partitions

Kafka guarantees message ordering **only within a single partition**, not across the entire topic.
Using a consistent **Message Key** (such as `orderId`) ensures all lifecycle events for that order land in the **same partition** in exact sequence.

```mermaid
flowchart LR
    E1["Key: order-101 | OrderPlaced"] --> Hash["hash(key) % 3"]
    E2["Key: order-101 | OrderPrepared"] --> Hash
    E3["Key: order-101 | OrderDelivered"] --> Hash
    E4["Key: order-202 | OrderPlaced"] --> Hash

    Hash -->|"Routes to Partition 1"| P1["Partition 1: [order-101 Placed] -> [order-101 Prepared] -> [order-101 Delivered]"]
    Hash -->|"Routes to Partition 0"| P0["Partition 0: [order-202 Placed]"]
    P2["Partition 2: (empty)"]
```

---

## 4. Consumer Groups: Scaling vs. Pub/Sub

- **Same Consumer Group (`notification-group`):** Partitions are **divided** among instances (Queue / Load-Balancing behavior).
- **Different Consumer Groups (`notification-group` vs. `analytics-group`):** Every group receives **all** messages independently (Pub/Sub behavior).

```mermaid
flowchart TB
    subgraph Topic["Topic: orders.created (3 Partitions)"]
        P0["Partition 0"]
        P1["Partition 1"]
        P2["Partition 2"]
    end

    subgraph G1["Group A: notification-group (3 consumers = 1 partition each)"]
        C1["Consumer A1"]
        C2["Consumer A2"]
        C3["Consumer A3"]
    end

    subgraph G2["Group B: analytics-group (1 consumer = reads all 3 partitions)"]
        B1["Consumer B1"]
    end

    P0 --> C1
    P1 --> C2
    P2 --> C3

    P0 --> B1
    P1 --> B1
    P2 --> B1
```

> **Rule of thumb:** Having more consumers in a single group than the number of partitions leaves extra consumers **idle**.

---

## 5. Retry & Dead Letter Topic (DLT) Flow

When a consumer fails to process a corrupt/failing ("poison pill") event, non-blocking retries prevent it from stalling the entire partition.

```mermaid
sequenceDiagram
    participant K as orders.created
    participant C as @KafkaListener (Consumer)
    participant R as Retry Topics (-retry-0, -retry-1)
    participant D as orders.created-dlt (@DltHandler)

    K->>C: Deliver Event (order-999)
    C--xC: Processing Fails (Exception)
    C->>R: Forward to Retry Topic (Attempt 1)
    R->>C: Redeliver after backoff (e.g. 2s)
    C--xC: Still Fails
    C->>R: Forward to Retry Topic (Attempt 2)
    R->>C: Redeliver after backoff (e.g. 4s)
    C--xC: Still Fails (Max Attempts Reached)
    C->>D: Route to Dead Letter Topic (DLT)
    Note over D: Alert / Inspect / Replay later without blocking other orders
```
