# Async Order Processing Service

Spring Boot service that accepts order creation requests over HTTP and processes them asynchronously via RabbitMQ. Includes idempotency (duplicate detection), retry queues, and a dead-letter queue (DLQ) for failed messages.

---

## Tech Stack

- **Java 25** · **Spring Boot 4.0.1**
- **PostgreSQL** – processed-message store (idempotency)
- **Flyway** – database migrations
- **RabbitMQ** – message broker (AMQP)
- **Spring AMQP** – producer/consumer, manual ack, JSON messages

---

## What’s Implemented

### 1. Order creation API

- **`POST /orders`** – Accepts a JSON body (`customerId`, `amount`, `currency`), generates an `orderId`, and publishes an `OrderMessage` to RabbitMQ. Returns **202 Accepted** with body `"Order accepted for processing"`.
- Request body is validated (`CreateOrderRequest`: `customerId`, `amount`, `currency` required).

### 2. Async processing

- **Producer** (`OrderMessageProducer`): Sends `OrderMessage` to exchange `order.exchange` with routing key `order.created`.
- **Consumer** (`OrderMessageConsumer`): Listens on `order.processing.queue` with **manual ack**. On success it marks the order as processed and acks; on failure it acks and republishes to retry or DLQ (see below).

### 3. Idempotency / duplicate check

- **Processed messages table**: `processed_messages(idempotency_key UUID, processed_at TIMESTAMP)` – populated by Flyway migration `V1__processed_messages_table.sql`.
- **Repository** (`ProcessedMessageRepository`): `exists(orderId)` and `markAsProcessed(orderId)` using `JdbcTemplate`.
- **Consumer behaviour**:
  - Before processing, checks `processedMessageRepository.exists(orderId)`.
  - If the order was already processed → **ack immediately** and return (no reprocessing, no retry/DLQ publish).
  - If new → process, then `markAsProcessed(orderId)`, then ack.
- **Unit test**: `OrderMessageConsumerTest.handleOrderCreated_whenOrderAlreadyProcessed_acksWithoutProcessing` verifies that when `exists(orderId)` is true, the consumer acks once and does not call `markAsProcessed` or `convertAndSend` (no retry/DLQ).

### 4. Retries and DLQ

- **Retry flow**: On processing failure, consumer increments `x-retry-count` and publishes to:
  - **Retry 1** → `order.retry.1` (TTL 10s) → then back to main queue (`order.created`).
  - **Retry 2** → `order.retry.2` (TTL 30s) → then back to main queue.
  - **After 2 retries** → published to **DLQ** with routing key `order.failed` (`order.processing.dlq`).
- **Header**: `x-retry-count` is read/written with type-safe handling (numeric header).
- **Logging**: Warn when sending to retry; error when sending to DLQ.
- **Simulated failure**: In `processOrder`, orders with `amount > 20000` throw to exercise retry/DLQ (can be removed or made configurable).

### 5. RabbitMQ topology

- **Exchange**: `order.exchange` (direct).
- **Queues**: `order.processing.queue`, `order.processing.retry.1`, `order.processing.retry.2`, `order.processing.dlq`.
- **Bindings**: Main queue ← `order.created`; retry queues ← `order.retry.1` / `order.retry.2`; DLQ ← `order.failed`. Retry queues use dead-letter back to main queue.
- **Listener**: Manual ack via `rabbitListenerContainerFactory` and `Channel.basicAck(deliveryTag, false)`.

### 6. Configuration

- **Server**: Port **9004** (`server.port` in `application.yaml`).
- **Database**: URL, username, password from env with defaults:
  - `SPRING_DATASOURCE_URL` (default: `jdbc:postgresql://localhost:5433/order_processing`)
  - `SPRING_DATASOURCE_USERNAME` (default: `postgres`)
  - `SPRING_DATASOURCE_PASSWORD` (default: `segestina`)
- **`.env`**: Create a `.env` in the project root with the above variables (or set them in the environment). `.env` is gitignored. Spring Boot reads standard env vars; use an IDE plugin or `source .env` (e.g. `export $(grep -v '^#' .env | xargs)`) to load `.env` before running.
- **RabbitMQ**: `localhost:5672`, guest/guest, vhost `/`, configured in `application.yaml`.

### 7. Tests

- **`OrderMessageConsumerTest`** (JUnit 5 + Mockito):
  - **Duplicate check**: `handleOrderCreated_whenOrderAlreadyProcessed_acksWithoutProcessing` – repository returns “exists”; assert single ack, no `markAsProcessed`, no `convertAndSend`.
  - **Happy path**: `handleOrderCreated_whenOrderNotProcessed_processesAndMarksAsProcessed` – repository returns “not exists”; assert `markAsProcessed` and ack.
- **`AsyncOrderProcessingServiceApplicationTests`**: context load (smoke test).

---

## How to Run

### Prerequisites

- Java 25
- PostgreSQL (e.g. on port 5433) with database `order_processing`
- RabbitMQ (e.g. localhost:5672)

### Steps

1. **Database**: Ensure PostgreSQL is running and the DB exists. Flyway will create `processed_messages` on first run.
2. **Environment** (optional): Copy or create `.env` with DB (and any overrides):
   ```bash
   SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/order_processing
   SPRING_DATASOURCE_USERNAME=postgres
   SPRING_DATASOURCE_PASSWORD=segestina
   ```
   Load it if needed (e.g. `set -a && source .env && set +a` or use your IDE).
3. **Start the app**:
   ```bash
   ./mvnw spring-boot:run
   ```
4. **Create an order**:
   ```bash
   curl -X POST http://localhost:9004/orders \
     -H "Content-Type: application/json" \
     -d '{"customerId":"970e8400-e29b-41d4-a716-446695440000","amount":100,"currency":"NGN"}'
   ```
   Expect **202 Accepted** and `"Order accepted for processing"`. Check logs for consumer processing and (for amount &gt; 20000) retry/DLQ behaviour.

### Run tests

```bash
./mvnw test
```

Single test class:

```bash
./mvnw test -Dtest=OrderMessageConsumerTest
```

---

## Project layout (main parts)

```
src/main/java/com/michael/asyncorder/
├── AsyncOrderProcessingServiceApplication.java
├── controller/
│   └── OrderController.java          # POST /orders
├── dto/
│   ├── CreateOrderRequest.java
│   └── OrderMessage.java
├── messaging/
│   ├── config/
│   │   └── RabbitMQConfig.java       # Exchange, queues, bindings, manual ack factory
│   ├── consumer/
│   │   └── OrderMessageConsumer.java # Listener, idempotency, retry/DLQ
│   └── producer/
│       └── OrderMessageProducer.java
└── repository/
    └── ProcessedMessageRepository.java

src/main/resources/
├── application.yaml                   # Server port 9004, DB env vars, RabbitMQ, logging
└── db/migration/
    └── V1__processed_messages_table.sql

src/test/java/.../messaging/consumer/
└── OrderMessageConsumerTest.java     # Duplicate check + happy path
```

---

## Summary

- **API**: `POST /orders` → publish to RabbitMQ → 202 Accepted.
- **Processing**: Consumer on `order.processing.queue` with manual ack; idempotency via `processed_messages` and duplicate check before processing.
- **Resilience**: Retry 1 → Retry 2 → DLQ; `x-retry-count`; type-safe header handling and logging.
- **Config**: Port 9004; DB from env (`.env`); RabbitMQ in `application.yaml`.
- **Tests**: Duplicate-check test and happy-path test for `OrderMessageConsumer`.
