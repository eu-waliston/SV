# 🛒 SmartCart Live

### Real-Time E-Commerce Intelligence Platform

**Reactive APIs · Distributed Systems · Event Streaming · Real-Time Analytics**

<p align="center">
  <img src="https://img.shields.io/badge/Scala-2.13.18-DC322F?logo=scala&logoColor=white" />
  <img src="https://img.shields.io/badge/Play_Framework-2.9.11-00A98F?logo=playframework&logoColor=white" />
  <img src="https://img.shields.io/badge/Akka-2.11.0-15A9CE" />
  <img src="https://img.shields.io/badge/Apache_Spark-3.5.2-E25A1C?logo=apachespark&logoColor=white" />
  <img src="https://img.shields.io/badge/Apache_Kafka-3.7-231F20?logo=apachekafka&logoColor=white" />
  <img src="https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white" />
  <img src="https://img.shields.io/badge/License-MIT-8b5cf6.svg" />
</p>

<p align="center">
  <strong>A distributed, event-driven e-commerce platform built with the Scala ecosystem.</strong>
  <br />
  Connecting reactive HTTP services, actor-based concurrency, event streaming, and real-time data processing.
</p>

---

## Overview

**SmartCart Live** is a real-time e-commerce intelligence platform designed to demonstrate how modern distributed systems can process user activity, maintain application state, and extract business insights from continuously flowing data.

The platform captures storefront interactions such as product views, cart updates, and purchases, transforming them into structured events that flow through a distributed processing pipeline.

Built around three major Scala ecosystem technologies, SmartCart Live combines:

- **Play Framework:** Reactive HTTP APIs and application services.
- **Akka:** Actor-based concurrency and asynchronous stream processing.
- **Apache Spark:** Distributed data processing and streaming analytics.
- **Apache Kafka:** Event transportation and durable event streaming.
- **PostgreSQL:** Relational persistence.

Rather than treating these technologies as isolated demonstrations, the project explores their integration within a cohesive, modular architecture.

## Architecture

The system follows an event-driven architecture in which application events are captured, published, transported, and processed asynchronously.

```mermaid
flowchart LR
    CLIENT["🌐 Client Application"]

    subgraph API["🎭 Play Framework"]
        REST["REST Controllers"]
        SLICK["Slick ORM"]
        QUEUE["SourceQueue"]
    end

    subgraph ENGINE["⚙️ Akka Ecosystem"]
        ACTOR["Cart Actors"]
        STREAM["Akka Streams"]
    end

    subgraph INFRA["Infrastructure"]
        DB[("PostgreSQL")]
        KAFKA[("Apache Kafka")]
    end

    subgraph ANALYTICS["📊 Apache Spark"]
        PARSE["Event Parsing"]
        WINDOW["Window Aggregations"]
        METRICS["Analytics Output"]
    end

    CLIENT --> REST
    REST --> SLICK
    SLICK --> DB
    REST --> QUEUE
    QUEUE --> STREAM
    STREAM --> ACTOR
    STREAM --> KAFKA
    KAFKA --> PARSE
    PARSE --> WINDOW
    WINDOW --> METRICS

    style API fill:#075e54,color:#fff
    style ENGINE fill:#075985,color:#fff
    style INFRA fill:#27272a,color:#fff
    style ANALYTICS fill:#9a3412,color:#fff
```

### Event Processing Flow

1. **Event Ingestion:** The client sends HTTP requests representing storefront interactions.
2. **API Processing:** Play receives the request and coordinates persistence and event publication.
3. **Persistence:** Slick handles relational database operations through PostgreSQL.
4. **Event Dispatch:** Events are offered to an Akka SourceQueue.
5. **Stream Processing:** Akka Streams manages asynchronous event delivery and backpressure.
6. **Event Distribution:** Structured JSON events are published to Kafka.
7. **Analytics Processing:** Spark Structured Streaming consumes and parses incoming events.
8. **Metric Generation:** Window-based aggregations produce real-time business insights.

The architecture separates transactional operations from analytical processing, allowing each component to focus on its own responsibility.

## Technology Stack

| Layer | Technology | Responsibility |
|---|---|---|
| Language | Scala 2.13.18 | Application development |
| Build System | sbt 1.10.x | Multi-module dependency management |
| API | Play Framework 2.9.11 | HTTP endpoints and application services |
| Persistence | Slick 3.5.2 | Type-safe database access |
| Database | PostgreSQL 16 | Relational data storage |
| Concurrency | Akka Typed 2.11.0 | Actor-based state management |
| Streaming | Akka Streams | Asynchronous event pipelines |
| Messaging | Apache Kafka 3.7 | Event distribution |
| Analytics | Apache Spark 3.5.2 | Structured Streaming and aggregations |
| Infrastructure | Docker Compose | Local development environment |

## Project Structure

```text
smartcart-live/
│
├── build.sbt
├── docker-compose.yml
├── project/
│   └── plugins.sbt
│
├── smartcart-common/
│   └── src/main/scala/com/smartcart/domain/
│       └── Events.scala
│
├── smartcart-api/
│   ├── app/
│   │   ├── controllers/
│   │   │   └── CartController.scala
│   │   ├── models/
│   │   │   └── CartTable.scala
│   │   └── modules/
│   └── conf/
│       └── application.conf
│
├── smartcart-engine/
│   └── src/main/scala/com/smartcart/engine/
│       └── KafkaPublisher.scala
│
└── smartcart-analytics/
    └── src/main/scala/com/smartcart/analytics/
        └── TrendingProductsJob.scala
```

### Module Responsibilities

| Module | Type | Responsibility |
|---|---|---|
| smartcart-common | Library | Shared domain models and event serialization |
| smartcart-api | Play Application | REST API, persistence, and event ingestion |
| smartcart-engine | Library | Akka actors, streams, and Kafka publishing |
| smartcart-analytics | Application | Kafka consumption and Spark analytics |

## Quick Start

### Prerequisites

Make sure the following tools are installed:

- JDK 11+
- Scala 2.13+
- sbt 1.10+
- Docker
- Docker Compose

Verify your environment:

```bash
java -version
sbt --version
docker --version
docker compose version
```

### 1. Clone the repository

```bash
git clone https://github.com/your-username/smartcart-live.git

cd smartcart-live
```

### 2. Start infrastructure

```bash
docker compose up -d
```

This starts the local infrastructure:

| Service | Port |
|---|---|
| PostgreSQL | 5432 |
| Kafka | 9092 |

### 3. Initialize the database

Create the required table:

```bash
docker exec -it smartcart-live-postgres-1 \
  psql -U postgres -d smartcart
```

Execute:

```sql
CREATE TABLE IF NOT EXISTS cart_items (
    id BIGSERIAL PRIMARY KEY,
    user_id VARCHAR NOT NULL,
    item_id VARCHAR NOT NULL,
    price NUMERIC(10,2) NOT NULL
);
```

### 4. Start the analytics engine

In the first terminal:

```bash
sbt "analytics/runMain com.smartcart.analytics.TrendingProductsJob"
```

The Spark application will connect to Kafka and wait for incoming events.

### 5. Start the API

In another terminal:

```bash
sbt "api/run"
```

The API will be available at:

```text
http://localhost:9000
```

### 6. Generate sample events

Simulate multiple users interacting with the storefront:

```bash
curl -X POST \
  "http://localhost:9000/cart/user1/items/itemA?price=29.99"

curl -X POST \
  "http://localhost:9000/cart/user2/items/itemA?price=29.99"

curl -X POST \
  "http://localhost:9000/cart/user3/items/itemB?price=9.99"
```

### 7. Observe real-time analytics

The Spark terminal should display aggregated results as events are processed.

Example output:

```text
+--------------------+-------+--------+
|window              |itemId |addCount|
+--------------------+-------+--------+
|[2026-12-01 14:00..]|itemA  |2       |
|[2026-12-01 14:00..]|itemB  |1       |
+--------------------+-------+--------+
```

You now have a locally running event-driven pipeline connecting an HTTP API, Kafka, and Spark Structured Streaming.

*Note: The output above is illustrative. Actual timestamps and aggregation results depend on the execution window and incoming events.*

## API Reference

### Available Endpoints

| Method | Endpoint | Description |
|---|---|---|
| POST | `/cart/:userId/items/:itemId?price=...` | Add an item to the cart |
| GET | `/cart/:userId` | Retrieve cart contents |
| DELETE | `/cart/:userId/items/:itemId` | Remove an item from the cart |

### Add an Item

```bash
curl -X POST \
  "http://localhost:9000/cart/user1/items/itemA?price=29.99"
```

Example response:

```json
{
  "status": "added"
}
```

### Retrieve Cart Contents

```bash
curl \
  "http://localhost:9000/cart/user1"
```

Example response:

```json
[
  {
    "id": 1,
    "userId": "user1",
    "itemId": "itemA",
    "price": 29.99
  }
]
```

### Event Structure

Events are represented as structured JSON objects.

```json
{
  "userId": "user-1",
  "itemId": "itemA",
  "price": 29.99,
  "timestamp": 1733055600000
}
```

### Event Types

| Event | Description | Payload |
|---|---|---|
| ItemAdded | A product is added to a cart | Product price |
| ItemRemoved | A product is removed from a cart | Product identifier |
| PurchaseCompleted | A purchase is completed | Purchase price |

## Real-Time Analytics

The analytics module uses Apache Spark Structured Streaming to process incoming Kafka events and calculate window-based metrics.

### Implemented

| Metric | Description | Status |
|---|---|---|
| Trending Products | Ranks products by ItemAdded event frequency | Implemented |
| Window Aggregations | Groups events into time-based windows | Implemented |
| Kafka Consumption | Processes incoming event streams | Implemented |

### Planned Analytics

| Metric | Description |
|---|---|
| Cart Abandonment | Identifies carts with removals and no completed purchases |
| Real-Time Revenue | Calculates revenue from completed purchases |
| Active Sessions | Tracks distinct users within a configurable time window |

## Engineering Concepts

SmartCart Live explores several important software engineering concepts:

- **Event-Driven Architecture:** Decoupling application operations through asynchronous events.
- **Reactive Systems:** Building responsive and resilient processing pipelines.
- **Actor Model:** Managing concurrent application state through isolated actors.
- **Backpressure:** Controlling event flow to prevent downstream overload.
- **Stream Processing:** Processing continuous data streams without relying exclusively on batch execution.
- **Windowed Aggregations:** Calculating business metrics over defined time intervals.
- **Modular Architecture:** Separating application concerns into independently organized modules.
- **Distributed Systems:** Integrating services and infrastructure through asynchronous communication.

## Roadmap

### Completed

- [x] Multi-module sbt project structure.
- [x] Play Framework REST API.
- [x] Slick persistence integration.
- [x] Akka Streams event pipeline.
- [x] Kafka event publishing.
- [x] Spark Structured Streaming integration.
- [x] Window-based product trend aggregation.

### Planned

- [ ] Persist analytical metrics to PostgreSQL.
- [ ] Build a live analytics dashboard.
- [ ] Implement per-user Cart Actors with snapshotting.
- [ ] Add a metrics endpoint (`GET /dashboard/metrics`).
- [ ] Integrate Prometheus monitoring.
- [ ] Add integration tests using Testcontainers.
- [ ] Implement GitHub Actions CI/CD.
- [ ] Containerize individual application modules.
- [ ] Provide Grafana dashboard templates.

## Testing

Run the project test suite:

```bash
sbt test
```

Run individual module tests:

```bash
sbt api/test
sbt engine/test
sbt analytics/test
```

*Note: Comprehensive test coverage is still part of the development roadmap.*

## Contributing

Contributions, improvements, and architectural discussions are welcome.

1. Fork the repository.
2. Create a feature branch:

   ```bash
   git checkout -b feat/my-feature
   ```

3. Commit your changes following Conventional Commits:

   ```bash
   git commit -m "feat: add my feature"
   ```

4. Push your branch:

   ```bash
   git push origin feat/my-feature
   ```

5. Open a Pull Request.

For major changes, open an issue first to discuss the proposed implementation.

## License

This project is licensed under the MIT License.

---

<p align="center">
  <strong>Built with Scala, distributed systems, and a passion for real-time engineering.</strong>
  <br />
  <br />
  ⭐ If you find this project interesting, consider giving it a star.
</p>