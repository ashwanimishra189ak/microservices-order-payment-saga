# Microservices Order & Payment System

Event-driven microservices platform built with **Spring Boot 4.1**, **Apache Kafka**, **MySQL 8**, **JUnit 5**, **JaCoCo**, and **Jenkins CI**.

## Architecture

The system coordinates distributed order fulfillment across three isolated microservices using the **Orchestration-based Saga Pattern** and **Idempotent Kafka Consumers**:

- **`order-service` (port `8081`, MySQL `orders_db`)**: Exposes the REST API, persists orders and Saga audit logs (`saga_step_logs`), and orchestrates forward execution and compensating rollbacks.
- **`inventory-service` (port `8082`, MySQL `inventory_db`)**: Manages product stock with pessimistic row locking (`PESSIMISTIC_WRITE`), handles stock reservations, and executes compensating stock releases.
- **`payment-service` (port `8083`, MySQL `payments_db`)**: Manages customer wallet accounts, processes charges, and executes compensating refunds.
- **`common-events`**: Shared Kafka topic constants, immutable Saga command/event contracts, and Jackson 3 JSON codec (`EventJsonCodec`).

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant Order as order-service
    participant Kafka as Apache Kafka
    participant Inv as inventory-service
    participant Pay as payment-service

    Client->>Order: POST /api/orders (Idempotency-Key)
    Order->>Kafka: ReserveInventoryCommand [inventory-commands]
    Kafka->>Inv: Consume idempotently (processed_events)
    alt Stock available
        Inv->>Kafka: InventoryReservedEvent [inventory-events]
        Kafka->>Order: Transition -> INVENTORY_RESERVED
        Order->>Kafka: ProcessPaymentCommand [payment-commands]
        Kafka->>Pay: Consume idempotently (processed_events)
        alt Payment succeeds
            Pay->>Kafka: PaymentProcessedEvent [payment-events]
            Kafka->>Order: Transition -> COMPLETED
        else Payment fails (Saga Compensation)
            Pay->>Kafka: PaymentFailedEvent [payment-events]
            Kafka->>Order: Transition -> COMPENSATING
            Order->>Kafka: ReleaseInventoryCommand [inventory-commands]
            Kafka->>Inv: Release stock -> InventoryReleasedEvent
            Kafka->>Order: Transition -> ROLLED_BACK
        end
    else Stock unavailable
        Inv->>Kafka: InventoryReservationFailedEvent [inventory-events]
        Kafka->>Order: Transition -> CANCELLED
    end
```

## Saga Pattern & Idempotency Design

1. **Orchestration State Machine (`OrderStatus`)**:
   - `PENDING` -> `INVENTORY_RESERVED` -> `COMPLETED` (happy path)
   - `PENDING` -> `CANCELLED` (inventory reservation rejected)
   - `INVENTORY_RESERVED` -> `COMPENSATING` -> `ROLLED_BACK` (payment failed -> releases reserved stock)
   - `COMPLETED` -> `COMPENSATING` -> `ROLLED_BACK` (order cancelled -> refunds payment, then releases stock)
2. **After-Commit Kafka Publishing**: All outbound Kafka commands and events are published via `TransactionSynchronization.afterCommit()` so consumers never observe events for uncommitted database transactions.
3. **Dual-Layer Idempotent Consumers**:
   - **Event-ID Deduplication**: Every service persists processed Kafka `eventId` values in its own `processed_events` table (`PRIMARY KEY`) inside the same `@Transactional` boundary as business state updates.
   - **Business-Key Uniqueness**: `inventory_reservations.order_id` and `payments.order_id` carry `UNIQUE` constraints so duplicate commands with distinct `eventId`s cannot double-reserve stock or double-charge customers.
   - **HTTP Idempotency**: `POST /api/orders` accepts `Idempotency-Key` (or `clientRequestId`) to return existing orders safely on client retries.

## Kafka Topics

| Topic | Producer | Consumer | Messages |
| :--- | :--- | :--- | :--- |
| `inventory-commands` | `order-service` | `inventory-service` | `RESERVE`, `RELEASE` |
| `inventory-events` | `inventory-service` | `order-service` | `INVENTORY_RESERVED`, `INVENTORY_RESERVATION_FAILED`, `INVENTORY_RELEASED` |
| `payment-commands` | `order-service` | `payment-service` | `PROCESS`, `REFUND` |
| `payment-events` | `payment-service` | `order-service` | `PAYMENT_PROCESSED`, `PAYMENT_FAILED`, `PAYMENT_REFUNDED` |

## Running Locally with Docker Compose (MySQL + Kafka)

```bash
docker compose up --build
```

MySQL databases (`orders_db`, `inventory_db`, `payments_db`) are initialized automatically by [mysql-init/init.sql](mysql-init/init.sql), and Kafka runs in KRaft mode.

To also launch a local Jenkins server:

```bash
docker compose --profile ci up -d jenkins
```

### Seeded Demo Data

- **Inventory SKUs**: `SKU-LAPTOP` (25), `SKU-MONITOR` (40), `SKU-KEYBOARD` (100)
- **Customer Accounts**: `cust-1` (`$5000.00`), `cust-low` (`$25.00` — triggers payment failure and Saga rollback on orders above `$25`)

### Sample API Calls

```bash
# Happy path order (completes Saga)
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-order-1" \
  -d '{"customerId":"cust-1","productId":"SKU-LAPTOP","quantity":1,"unitPrice":1200.00}'

# Trigger Saga rollback (insufficient balance -> releases inventory)
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-low","productId":"SKU-MONITOR","quantity":1,"unitPrice":300.00}'

# Cancel a completed order (refunds payment + releases inventory)
curl -X POST http://localhost:8081/api/orders/<ORDER_ID>/cancel \
  -H "Content-Type: application/json" \
  -d '{"reason":"Customer requested cancellation"}'
```

## Running Tests & Coverage Locally

```bash
mvn clean test
```

Tests run against **H2 in MySQL compatibility mode** (`MODE=MySQL`) and an in-memory **`@EmbeddedKafka`** broker, generating JUnit XML reports in `**/target/surefire-reports` and JaCoCo coverage reports in `**/target/site/jacoco/index.html`.

## Jenkins CI Pipeline

The declarative [Jenkinsfile](Jenkinsfile) automates:
1. Checkout & tool verification (`Java`, `Maven`)
2. Parallel multi-module compile (`mvn -B -T 1C clean test-compile`)
3. JUnit 5 unit + EmbeddedKafka integration tests with JaCoCo instrumentation (`mvn -B test`)
4. Spring Boot executable JAR packaging (`mvn -B package -DskipTests`)
5. Coverage & build duration reporting (`junit`, `recordCoverage` with 80% line gate, artifact archiving)
