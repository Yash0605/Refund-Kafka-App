# Refund Kafka App

A Spring Boot lab application for publishing refund events to Apache Kafka and consuming them in a separate Kafka listener.

## Features

- REST endpoint for publishing refund events
- Kafka producer with idempotence enabled and acknowledgment configured for all replicas
- Kafka consumer with manual record acknowledgment
- JSON event serialization and deserialization
- H2 file-based persistence with Spring Data JPA
- Maven wrapper for consistent builds

## Technology

- Java 17
- Spring Boot 4.2.1
- Apache Kafka
- Spring Kafka
- Spring Web
- Spring Data JPA
- H2 Database
- Maven

## Project Structure

```text
refund-kafka-lab/
├── src/main/java/com/example/refund_kafka_lab/
│   ├── consumer/          # Kafka listener
│   ├── entity/            # JPA entities
│   ├── event/             # Refund event record
│   ├── producer/          # Kafka producer and REST controller
│   ├── repository/        # Spring Data repositories
│   └── service/           # Refund processing service
└── src/main/resources/application.properties
```

## Prerequisites

- Java 17 or later
- Apache Kafka running at `localhost:9092`
- Maven is optional because the Maven wrapper is included

## Start Kafka

Use an existing Kafka installation or run Kafka with Docker. The application expects the `customer-requests` topic, but Kafka will create it automatically when the producer or listener first accesses it if the broker permits automatic topic creation.

## Run the Application

```bash
cd refund-kafka-lab
bash mvnw spring-boot:run
```

On Windows:

```powershell
cd refund-kafka-lab
.\mvnw.cmd spring-boot:run
```

The application listens on port `8080` by default.

## Publish a Refund Event

Send a `POST` request to `http://localhost:8080/api/refund-events`.

```bash
curl --request POST http://localhost:8080/api/refund-events \
  --header "Content-Type: application/json" \
  --data '{
    "eventId": "evt-001",
    "eventType": "REFUND_REQUESTED",
    "customerId": "customer-123",
    "requestId": "request-456",
    "occurredAt": "2026-12-27T06:14:55Z"
  }'
```

The request fields are:

| Field | Description |
| --- | --- |
| `eventId` | Unique event identifier |
| `eventType` | Refund event type |
| `customerId` | Customer associated with the refund |
| `requestId` | Refund request identifier |
| `occurredAt` | Optional ISO-8601 event timestamp |

The response includes the Kafka partition and offset:

```text
Published to partition 0, offset 0
```

The consumer logs the event key, partition, offset, event ID, and event type.

## Configuration

The default settings are in `refund-kafka-lab/src/main/resources/application.properties`.

| Setting | Default | Purpose |
| --- | --- | --- |
| `spring.kafka.bootstrap-servers` | `localhost:9092` | Kafka broker address |
| `app.kafka.topic` | `customer-requests` | Refund event topic |
| `spring.kafka.consumer.group-id` | `refund-status-app` | Consumer group |
| `spring.kafka.listener.ack-mode` | `record` | Acknowledge each record |
| `spring.datasource.url` | `jdbc:h2:file:./data/refunddb` | H2 database location |

The H2 data is stored under `refund-kafka-lab/data/refunddb` while the application is running from the `refund-kafka-lab` directory.

## Run Tests

```bash
cd refund-kafka-lab
bash mvnw test
```
