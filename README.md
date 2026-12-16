# Microservices Order & Payment System

<p align="left">
  <img src="https://img.shields.io/badge/Java-21-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white" alt="Java 21" />
  <img src="https://img.shields.io/badge/Spring%20Boot-4.1.0-6DB33F?style=for-the-badge&logo=springboot&logoColor=white" alt="Spring Boot 4.1.0" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?style=for-the-badge&logo=apachekafka&logoColor=white" alt="Apache Kafka" />
  <img src="https://img.shields.io/badge/MySQL-8.4-4479A1?style=for-the-badge&logo=mysql&logoColor=white" alt="MySQL 8.4" />
  <img src="https://img.shields.io/badge/JaCoCo-91.7%25%20Line%20Coverage-10B981?style=for-the-badge" alt="JaCoCo Coverage" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker Compose" />
  <img src="https://img.shields.io/badge/Jenkins-CI%2FCD-D24939?style=for-the-badge&logo=jenkins&logoColor=white" alt="Jenkins CI" />
</p>

Event-driven Spring Boot microservices platform implementing the **Orchestration-based Saga Pattern**, **Idempotent Kafka Consumers**, and **Compensating Rollbacks** across **Apache Kafka** and **MySQL 8**, with **JUnit 5** + **`@EmbeddedKafka`** integration testing, **JaCoCo** code coverage, **Docker Compose**, and a declarative **Jenkins CI** pipeline.

---

## 1. Project Overview & Architecture

The system coordinates distributed order fulfillment across three isolated Spring Boot microservices, each backed by its own dedicated MySQL 8 database (`orders_db`, `inventory_db`, `payments_db`), plus a shared event contract module (`common-events`):

| Module | Port | MySQL Database | Responsibility |
| :--- | :---: | :--- | :--- |
| `order-service` | `8081` | `orders_db` | Exposes order REST APIs, persists order state and Saga audit trails, and orchestrates forward steps & compensating rollbacks over Kafka. |
| `inventory-service` | `8082` | `inventory_db` | Manages product stock with pessimistic locking, reserves inventory for orders, and releases stock during Saga compensation. |
| `payment-service` | `8083` | `payments_db` | Manages customer account wallets, processes debits, and issues compensating refunds on cancellations. |
| `common-events` | — | — | Shared Kafka topic constants (`KafkaTopics`), immutable Saga command/event records, and Jackson 3 JSON codec (`EventJsonCodec`). |

### System Topology

```mermaid
flowchart LR
    Client["REST Client / curl"] -->|"POST /api/orders (Idempotency-Key)"| Order["order-service (:8081)"]
    Order <-->|"JDBC"| OrdersDB[("MySQL 8: orders_db")]
    Order <-->|"inventory-commands / inventory-events\npayment-commands / payment-events"| Kafka["Apache Kafka 3.9 (KRaft)"]
    Kafka <--> Inv["inventory-service (:8082)"]
    Kafka <--> Pay["payment-service (:8083)"]
    Inv <-->|"PESSIMISTIC_WRITE"| InvDB[("MySQL 8: inventory_db")]
    Pay <-->|"PESSIMISTIC_WRITE"| PayDB[("MySQL 8: payments_db")]
    CI["Jenkins CI (Jenkinsfile)"] -.->|"mvn test + 80% JaCoCo Gate"| Order
```

### Saga Sequence Diagram (Happy Path & Compensating Rollback)

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant Order as order-service (8081)
    participant Kafka as Apache Kafka
    participant Inv as inventory-service (8082)
    participant Pay as payment-service (8083)

    Client->>Order: POST /api/orders (Idempotency-Key)
    Note over Order: Save Order (PENDING)<br/>Log: ORDER_CREATED
    Order->>Kafka: InventoryCommand.RESERVE [inventory-commands]
    Kafka->>Inv: Consume idempotently (processed_events)
    Note over Inv: Deduct stock (PESSIMISTIC_WRITE)<br/>Save InventoryReservation (RESERVED)
    Inv->>Kafka: InventoryEvent.INVENTORY_RESERVED [inventory-events]
    Kafka->>Order: Consume idempotently (processed_events)
    Note over Order: Status -> INVENTORY_RESERVED<br/>Log: INVENTORY_RESERVED
    Order->>Kafka: PaymentCommand.PROCESS [payment-commands]
    Kafka->>Pay: Consume idempotently (processed_events)

    alt Happy Path: Sufficient Customer Balance
        Note over Pay: Debit wallet (PESSIMISTIC_WRITE)<br/>Save Payment (SUCCEEDED)
        Pay->>Kafka: PaymentEvent.PAYMENT_PROCESSED [payment-events]
        Kafka->>Order: Consume idempotently
        Note over Order: paymentCaptured = true<br/>Status -> COMPLETED<br/>Log: ORDER_COMPLETED
    else Compensation Path: Payment Fails (e.g. Insufficient Funds)
        Note over Pay: Save Payment (FAILED)
        Pay->>Kafka: PaymentEvent.PAYMENT_FAILED [payment-events]
        Kafka->>Order: Consume idempotently
        Note over Order: Status -> COMPENSATING<br/>Log: PAYMENT_FAILED
        Order->>Kafka: InventoryCommand.RELEASE [inventory-commands]
        Kafka->>Inv: Consume idempotently
        Note over Inv: Restore availableQuantity<br/>Reservation -> RELEASED
        Inv->>Kafka: InventoryEvent.INVENTORY_RELEASED [inventory-events]
        Kafka->>Order: Consume idempotently
        Note over Order: inventoryReserved = false<br/>Status -> ROLLED_BACK<br/>Log: SAGA_ROLLED_BACK
    end
```

*Additional Saga Paths Supported in Code:*
- **Early Inventory Rejection**: If stock is insufficient or a SKU does not exist, `inventory-service` emits `INVENTORY_RESERVATION_FAILED` and `order-service` transitions `PENDING` → `CANCELLED` (`INVENTORY_RESERVATION_FAILED` step log) with no compensation required.
- **Post-Completion Cancellation (`POST /api/orders/{orderId}/cancel`)**: When a `COMPLETED` order is cancelled, `order-service` enters `COMPENSATING` and emits `PaymentCommand.REFUND` first; once `PAYMENT_REFUNDED` is received, it emits `InventoryCommand.RELEASE`, and on `INVENTORY_RELEASED` transitions to `ROLLED_BACK`.

### Kafka Topics

| Topic | Partitions | Producer | Consumer | Message Contract |
| :--- | :---: | :--- | :--- | :--- |
| `inventory-commands` | 3 | `order-service` | `inventory-service` | `InventoryCommand` (`RESERVE`, `RELEASE`) |
| `inventory-events` | 3 | `inventory-service` | `order-service` | `InventoryEvent` (`INVENTORY_RESERVED`, `INVENTORY_RESERVATION_FAILED`, `INVENTORY_RELEASED`) |
| `payment-commands` | 3 | `order-service` | `payment-service` | `PaymentCommand` (`PROCESS`, `REFUND`) |
| `payment-events` | 3 | `payment-service` | `order-service` | `PaymentEvent` (`PAYMENT_PROCESSED`, `PAYMENT_FAILED`, `PAYMENT_REFUNDED`) |

### Resilience & Consistency Features

- **HTTP `Idempotency-Key` Deduplication**: `POST /api/orders` reads the `Idempotency-Key` header (falling back to `clientRequestId` in the JSON body) and persists it in `orders.client_request_id` (`UNIQUE`). Retries—including concurrent duplicate submissions handled via `DataIntegrityViolationException` fallback—return the existing `OrderResponse` without starting a duplicate Saga.
- **Dual-Layer Kafka Event Deduplication**:
  - **Event-ID Deduplication (`processed_events`)**: Every service records consumed `eventId` values in its own `processed_events` table (`PRIMARY KEY`) via `IdempotencyService.tryClaim(...)` inside the same `@Transactional` boundary as business updates, safely skipping sequential redeliveries and concurrent duplicates.
  - **Business-Key Uniqueness**: `inventory_reservations.order_id` and `payments.order_id` enforce `UNIQUE` constraints so retries bearing new `eventId`s cannot double-reserve inventory or double-charge a customer.
- **After-Commit Kafka Publishing**: `KafkaCommandPublisher` (`order-service`) and `KafkaEventPublisher` (`inventory-service`, `payment-service`) register `TransactionSynchronization.afterCommit()` callbacks so Kafka commands/events are only published after the local MySQL transaction commits.
- **Concurrency Control**: `InventoryItemRepository.findByProductIdForUpdate` and `CustomerAccountRepository.findByCustomerIdForUpdate` use `@Lock(LockModeType.PESSIMISTIC_WRITE)` alongside JPA `@Version` optimistic locking on `Order`, `InventoryItem`, and `CustomerAccount`.
- **Saga Audit Logging (`saga_step_logs`)**: Every Saga state transition and compensating action is appended to `orders_db.saga_step_logs` and returned chronologically in `OrderResponse.sagaSteps`.

---

## 2. Tech Stack

- **Language & Build**: Java 21 (`maven.compiler.release=21`), Multi-Module Apache Maven
- **Frameworks**: Spring Boot `4.1.0`, Spring Web MVC (`spring-boot-starter-webmvc`), Spring Data JPA (Hibernate), Spring Validation, Spring Boot Actuator
- **Messaging & Serialization**: Spring Kafka (`spring-boot-starter-kafka`), Apache Kafka `3.9.0` (KRaft mode), Jackson 3 (`tools.jackson.databind.json.JsonMapper`)
- **Database**: MySQL `8.4` (`mysql-connector-j`), isolated schemas initialized via [mysql-init/init.sql](mysql-init/init.sql)
- **Containers & CI/CD**: Docker (multi-stage [Dockerfile](Dockerfile)), Docker Compose ([docker-compose.yml](docker-compose.yml)), Jenkins CI ([Jenkinsfile](Jenkinsfile))
- **Testing & Coverage**: JUnit 5 (JUnit Jupiter), Mockito, AssertJ, Spring Test `MockMvc`, Awaitility, `@EmbeddedKafka` (`spring-boot-starter-kafka-test`), H2 in MySQL compatibility mode (`MODE=MySQL`), JaCoCo `0.8.14`

---

## 3. Quick Start (Docker Compose)

### Start the Full Stack

Build the multi-stage images and start MySQL, Kafka (KRaft), and all three microservices in detached mode:

```bash
docker compose up -d --build
```

### Check Container Status, Health, & Logs

```bash
# View container status and healthchecks
docker compose ps

# Tail logs from all three microservices
docker compose logs -f order-service inventory-service payment-service

# Check Spring Boot Actuator health endpoints
curl -s http://localhost:8081/actuator/health
curl -s http://localhost:8082/actuator/health
curl -s http://localhost:8083/actuator/health
```

Inspect the isolated MySQL databases directly:

```bash
docker compose exec mysql mysql -uroot -proot -e "SHOW TABLES IN orders_db; SHOW TABLES IN inventory_db; SHOW TABLES IN payments_db;"
```

### Optional: Start Jenkins CI Container

`docker-compose.yml` defines an optional `ci` profile for Jenkins (`jenkins/jenkins:lts-jdk21` on host port `8080`, agent port `50000`):

```bash
docker compose --profile ci up -d jenkins
```

### Tear Down

```bash
# Stop and remove containers (preserves MySQL and Jenkins volumes)
docker compose down

# Stop and remove containers AND volumes (resets database state)
docker compose down -v
```

### Seeded Test Data (`!test` Profile)

On startup against an empty database, `InventoryDataSeeder` and `PaymentDataSeeder` (active when the `test` Spring profile is not set) populate:

**`inventory_db.inventory_items`**

| `productId` | `productName` | `availableQuantity` | `reservedQuantity` |
| :--- | :--- | :---: | :---: |
| `SKU-LAPTOP` | Developer Laptop | `25` | `0` |
| `SKU-MONITOR` | 27-inch 4K Monitor | `40` | `0` |
| `SKU-KEYBOARD` | Mechanical Keyboard | `100` | `0` |

**`payments_db.customer_accounts`**

| `customerId` | `customerName` | `balance` | Purpose |
| :--- | :--- | :---: | :--- |
| `cust-1` | Alice Johnson | `5000.00` | Happy-path orders (sufficient funds) |
| `cust-low` | Bob Limited | `25.00` | Payment-failure & Saga rollback demo on orders `> 25.00` |

---

## 4. API Reference & End-to-End Verification

### `order-service` (`http://localhost:8081`)

| Method | Endpoint | Description | Request Body / Headers |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/orders` | Create an order and start a Saga (`201 Created`) | Optional `Idempotency-Key` header; JSON `{ customerId, productId, quantity (>= 1), unitPrice (>= 0.01), clientRequestId? }` |
| `GET` | `/api/orders/{orderId}` | Fetch order status and `sagaSteps` (`200 OK` / `404`) | — |
| `GET` | `/api/orders` | List all orders, or filter by `?customerId=...` | — |
| `POST` | `/api/orders/{orderId}/cancel` | Cancel an order and trigger Saga compensation (`202 Accepted`) | Optional JSON `{ reason? }` |
| `GET` | `/actuator/health` | Service health (`health`, `info`, `metrics` exposed) | — |

### `inventory-service` (`http://localhost:8082`)

| Method | Endpoint | Description | Request Body |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/inventory` | List all `InventoryItem` records | — |
| `GET` | `/api/inventory/{productId}` | Get stock details for a SKU (`404` if missing) | — |
| `PUT` | `/api/inventory/{productId}` | Create or update SKU stock | JSON `{ productName, availableQuantity (>= 0) }` |
| `GET` | `/api/inventory/reservations/{orderId}` | Get `InventoryReservation` (`RESERVED`, `RELEASED`, `FAILED`) | — |

### `payment-service` (`http://localhost:8083`)

| Method | Endpoint | Description | Request Body |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/payments/accounts` | List all `CustomerAccount` wallets | — |
| `GET` | `/api/payments/accounts/{customerId}` | Get account balance (`404` if missing) | — |
| `PUT` | `/api/payments/accounts/{customerId}` | Create or update customer wallet | JSON `{ customerName, balance (>= 0.00) }` |
| `GET` | `/api/payments/orders/{orderId}` | Get `Payment` record (`SUCCEEDED`, `FAILED`, `REFUNDED`) | — |

> **Error Response Shape (`GlobalExceptionHandler`)**: Validation errors (`400 Bad Request`) and missing resources (`404 Not Found`) return `{ "timestamp", "status", "error", "message" }`.

---

### End-to-End `curl` Verification Scenarios

> **Windows PowerShell note**: Use `curl.exe` instead of `curl` (which aliases `Invoke-WebRequest`) and escape inner quotes or use single-quoted here-strings. The commands below use standard POSIX `curl`.

#### 1. Happy Path Order (`POST /api/orders` → Poll `GET /api/orders/{orderId}` → `COMPLETED`)

```bash
# Create an order for 2 keyboards @ 100.00 each (totalAmount = 200.00)
curl -i -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: test-order-001" \
  -d '{"customerId":"cust-1","productId":"SKU-KEYBOARD","quantity":2,"unitPrice":100.00}'
```

Copy the returned `id` (for example `<ORDER_ID>`) and poll `GET /api/orders/<ORDER_ID>`:

```bash
curl -s http://localhost:8081/api/orders/<ORDER_ID>
```

Expected final response fields:
- `"status": "COMPLETED"`
- `"totalAmount": 200.00`, `"inventoryReserved": true`, `"paymentCaptured": true`
- `"sagaSteps"`: `ORDER_CREATED` → `INVENTORY_RESERVED` → `ORDER_COMPLETED`

Verify downstream state in inventory and payments:

```bash
curl -s http://localhost:8082/api/inventory/SKU-KEYBOARD
curl -s http://localhost:8082/api/inventory/reservations/<ORDER_ID>
curl -s http://localhost:8083/api/payments/accounts/cust-1
curl -s http://localhost:8083/api/payments/orders/<ORDER_ID>
```

#### 2. Idempotent Retry Verification (Replaying `Idempotency-Key`)

Send the exact same `POST /api/orders` request with `Idempotency-Key: test-order-001`:

```bash
curl -i -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: test-order-001" \
  -d '{"customerId":"cust-1","productId":"SKU-KEYBOARD","quantity":2,"unitPrice":100.00}'
```

Expected behavior: returns the exact same `<ORDER_ID>` (`status: "COMPLETED"`) without creating a new order, deducting extra stock, or double-charging `cust-1`.

#### 3. Payment-Failure Saga Rollback (`cust-low` → `ROLLED_BACK`)

`cust-low` has a seeded balance of `25.00`. Ordering `1` `SKU-LAPTOP` at `1200.00` reserves inventory first, then fails payment and triggers a compensating `RELEASE` command:

```bash
# Create order exceeding cust-low's balance
curl -i -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: test-order-rollback-001" \
  -d '{"customerId":"cust-low","productId":"SKU-LAPTOP","quantity":1,"unitPrice":1200.00}'
```

Poll `GET /api/orders/<ROLLBACK_ORDER_ID>`:

```bash
curl -s http://localhost:8081/api/orders/<ROLLBACK_ORDER_ID>
```

Expected final response fields:
- `"status": "ROLLED_BACK"`
- `"inventoryReserved": false`, `"paymentCaptured": false`
- `"failureReason": "Insufficient funds for customer cust-low (balance=25.00, required=1200.00)"`
- `"sagaSteps"`: `ORDER_CREATED` → `INVENTORY_RESERVED` → `PAYMENT_FAILED` → `SAGA_ROLLED_BACK`

Confirm that `inventory-service` released the reserved laptop back to available stock and `payment-service` recorded `FAILED`:

```bash
curl -s http://localhost:8082/api/inventory/SKU-LAPTOP
curl -s http://localhost:8082/api/inventory/reservations/<ROLLBACK_ORDER_ID>
curl -s http://localhost:8083/api/payments/orders/<ROLLBACK_ORDER_ID>
```

#### 4. Cancel a Completed Order (Refund + Stock Release)

```bash
curl -i -X POST http://localhost:8081/api/orders/<ORDER_ID>/cancel \
  -H "Content-Type: application/json" \
  -d '{"reason":"Customer requested cancellation"}'
```

Polling `GET /api/orders/<ORDER_ID>` converges to `"status": "ROLLED_BACK"` after `PAYMENT_REFUNDED` and `SAGA_ROLLED_BACK`.

---

## 5. Testing & CI/CD Pipeline (`Jenkinsfile`)

### Running Tests Locally with Maven

Every service has `src/test/resources/application-test.yml`, configuring an in-memory **H2 database in MySQL compatibility mode** (`jdbc:h2:mem:*;MODE=MySQL;DB_CLOSE_DELAY=-1`), while integration tests run against an in-process **`@EmbeddedKafka`** KRaft broker (`partitions = 3`). Root [pom.xml](pom.xml) configures `maven-surefire-plugin` with the ByteBuddy `-javaagent` flag for JDK 21+/25 compatibility and binds `jacoco-maven-plugin` (`0.8.14`) to `prepare-agent` and `report`.

```bash
# Run all unit + @EmbeddedKafka integration tests and generate JaCoCo reports
mvn test

# Full clean build, tests, JaCoCo reports, and executable Spring Boot JARs
mvn clean package
```

**Latest Verified Build & Coverage Results (`mvn -o package`):**
- **Build Time**: `02:15 min` across all reactor modules
- **Tests**: **42 passed, 0 failures, 0 errors, 0 skipped**

| Module | JUnit Tests | Line Coverage | Instruction Coverage |
| :--- | :---: | :---: | :---: |
| `common-events` | 3 / 3 | 96.61% (57/59) | 97.43% (341/350) |
| `order-service` | 17 / 17 | 91.10% (307/337) | 91.31% (1271/1392) |
| `inventory-service` | 11 / 11 | 92.95% (211/227) | 91.15% (814/893) |
| `payment-service` | 11 / 11 | 90.21% (212/235) | 87.41% (826/945) |
| **Total** | **42 / 42** | **91.72% (787/858)** | **90.84% (3252/3580)** |

HTML coverage reports are generated per module at `<module>/target/site/jacoco/index.html`.

### Jenkins CI Pipeline (`Jenkinsfile`)

The declarative [Jenkinsfile](Jenkinsfile) runs across both Unix (`sh`) and Windows (`bat`) Jenkins agents (`MAVEN_OPTS = '-Xmx1024m'`):

1. **Checkout & Environment**: Checks out SCM and logs `java -version` and `mvn -version`.
2. **Build & Compile**: Runs `mvn -B clean test-compile`.
3. **JUnit Tests & JaCoCo Coverage**: Runs `mvn -B test`, executing unit, MockMvc controller, idempotency, and `@EmbeddedKafka` integration tests while recording JaCoCo execution data.
4. **Package Microservice JARs**: Runs `mvn -B package -DskipTests` to repackage runnable Spring Boot fat JARs.
5. **Report Coverage & Build Time**: Computes total pipeline duration from `PIPELINE_START_EPOCH` and parses each module's `jacoco.xml` via a `@NonCPS` helper (`extractJacocoMetrics`) to print per-module line and instruction coverage.
6. **Post-Build Actions (`always`)**:
   - Publishes JUnit test results via `junit '**/target/surefire-reports/*.xml'`.
   - Enforces an **80% project-wide JaCoCo line-coverage quality gate** (`recordCoverage` with `JACOCO` parser, `threshold: 80.0`, `metric: 'LINE'`, `unstable: true`).
   - Archives and fingerprints the executable microservice JARs (`*-service/target/*-service-*.jar`) and `jacoco.xml` reports.

> **Jenkins Plugin Prerequisite**: Ensure the Jenkins **JUnit** and **Coverage** (`recordCoverage`) plugins, JDK 21+, and Maven are installed on the Jenkins controller/agent.

---

## 6. Project Structure

```text
.
├── .gitignore
├── Dockerfile
├── Jenkinsfile
├── README.md
├── docker-compose.yml
├── pom.xml
├── mysql-init/
│   └── init.sql
├── common-events/
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/orderpayment/events/
│       │   ├── EventJsonCodec.java
│       │   ├── InventoryCommand.java
│       │   ├── InventoryEvent.java
│       │   ├── KafkaTopics.java
│       │   ├── PaymentCommand.java
│       │   └── PaymentEvent.java
│       └── test/java/com/orderpayment/events/
│           └── EventJsonCodecTest.java
├── order-service/
│   ├── pom.xml
│   └── src/
│       ├── main/
│       │   ├── java/com/orderpayment/order/
│       │   │   ├── OrderServiceApplication.java
│       │   │   ├── controller/{GlobalExceptionHandler,OrderController}.java
│       │   │   ├── domain/{Order,OrderStatus,ProcessedEvent,SagaStepLog}.java
│       │   │   ├── dto/{CancelOrderRequest,CreateOrderRequest,OrderResponse,SagaStepResponse}.java
│       │   │   ├── messaging/{KafkaCommandPublisher,KafkaConfig,OrderEventListener}.java
│       │   │   ├── repository/{OrderRepository,ProcessedEventRepository,SagaStepLogRepository}.java
│       │   │   └── service/{IdempotencyService,OrderNotFoundException,OrderSagaOrchestrator}.java
│       │   └── resources/application.yml
│       └── test/
│           ├── java/com/orderpayment/order/
│           │   ├── OrderKafkaSagaIntegrationTest.java
│           │   ├── controller/OrderControllerTest.java
│           │   └── service/{IdempotencyServiceTest,OrderSagaOrchestratorTest}.java
│           └── resources/application-test.yml
├── inventory-service/
│   ├── pom.xml
│   └── src/
│       ├── main/
│       │   ├── java/com/orderpayment/inventory/
│       │   │   ├── InventoryServiceApplication.java
│       │   │   ├── config/InventoryDataSeeder.java
│       │   │   ├── controller/{GlobalExceptionHandler,InventoryController}.java
│       │   │   ├── domain/{InventoryItem,InventoryReservation,ProcessedEvent,ReservationStatus}.java
│       │   │   ├── dto/UpsertInventoryRequest.java
│       │   │   ├── messaging/{InventoryCommandListener,KafkaConfig,KafkaEventPublisher}.java
│       │   │   ├── repository/{InventoryItemRepository,InventoryReservationRepository,ProcessedEventRepository}.java
│       │   │   └── service/{IdempotencyService,InventoryManagementService,InventoryNotFoundException}.java
│       │   └── resources/application.yml
│       └── test/
│           ├── java/com/orderpayment/inventory/
│           │   ├── InventoryKafkaIntegrationTest.java
│           │   ├── controller/InventoryControllerTest.java
│           │   └── service/{IdempotencyServiceTest,InventoryManagementServiceTest}.java
│           └── resources/application-test.yml
└── payment-service/
    ├── pom.xml
    └── src/
        ├── main/
        │   ├── java/com/orderpayment/payment/
        │   │   ├── PaymentServiceApplication.java
        │   │   ├── config/PaymentDataSeeder.java
        │   │   ├── controller/{GlobalExceptionHandler,PaymentController}.java
        │   │   ├── domain/{CustomerAccount,Payment,PaymentStatus,ProcessedEvent}.java
        │   │   ├── dto/UpsertAccountRequest.java
        │   │   ├── messaging/{KafkaConfig,KafkaEventPublisher,PaymentCommandListener}.java
        │   │   ├── repository/{CustomerAccountRepository,PaymentRepository,ProcessedEventRepository}.java
        │   │   └── service/{IdempotencyService,PaymentNotFoundException,PaymentProcessingService}.java
        │   └── resources/application.yml
        └── test/
            ├── java/com/orderpayment/payment/
            │   ├── PaymentKafkaIntegrationTest.java
            │   ├── controller/PaymentControllerTest.java
            │   └── service/{IdempotencyServiceTest,PaymentProcessingServiceTest}.java
            └── resources/application-test.yml
```
