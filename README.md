# Async Order Processing

Event-driven order processing system built with Apache Kafka, PostgreSQL, and Node.js/TypeScript.

Demonstrates three production patterns:
- **Transactional Outbox Pattern** — domain write + outbox INSERT in one transaction; relay publishes to Kafka
- **Saga Orchestration** — central orchestrator drives state machine with retries and compensating transactions
- **Idempotent Consumers** — `processed_events` table deduplicates Kafka re-deliveries

---

## Architecture

```
createOrder()
  → INSERT orders + outbox  (order_db)

OutboxRelay → Kafka: order.created

saga-orchestrator reads order.created
  → INSERT sagas (AWAITING_INVENTORY) + outbox  (saga_db)

OutboxRelay → Kafka: inventory.commands (RESERVE_INVENTORY)

inventory-service reads inventory.commands
  → UPDATE inventory + INSERT reservations + outbox  (inventory_db)

OutboxRelay → Kafka: inventory.events (INVENTORY_RESERVED)

saga-orchestrator reads inventory.events
  → UPDATE sagas (AWAITING_PAYMENT) + outbox  (saga_db)

OutboxRelay → Kafka: payment.commands (PROCESS_PAYMENT)

payment-service reads payment.commands
  → INSERT payments + outbox  (payment_db)

OutboxRelay → Kafka: payment.events (PAYMENT_PROCESSED)

saga-orchestrator reads payment.events
  → UPDATE sagas (COMPLETED) + outbox  (saga_db)

OutboxRelay → Kafka: order.events (ORDER_CONFIRMED)

order-service reads order.events
  → UPDATE orders (CONFIRMED)
```

### Services and databases

| Service | Entry point | Database | Kafka topics consumed |
|---|---|---|---|
| order-service | `src/services/orderService.ts` | order_db | `order.events` |
| inventory-service | `src/services/inventoryService.ts` | inventory_db | `inventory.commands` |
| payment-service | `src/services/paymentService.ts` | payment_db | `payment.commands` |
| saga-orchestrator | `src/saga/sagaOrchestrator.ts` | saga_db | `order.created`, `inventory.events`, `payment.events` |

Each service owns its own database — no shared schema, no cross-service queries. Services communicate only through Kafka.

---

## Prerequisites

- Docker
- Node.js 18+

---

## Setup

```bash
npm install
```

Start Kafka and PostgreSQL:

```bash
docker compose up
```

Wait ~15 seconds for Kafka and PostgreSQL to be ready.

---

## Running

Each service runs as an independent process. Open 5 terminals:

```bash
# Terminal 1
npm run order-service

# Terminal 2
npm run inventory-service

# Terminal 3
npm run payment-service

# Terminal 4
npm run saga-service

# Terminal 5 — once all 4 services are running
npm run demo
```

---

## Demo scenarios

### Scenario 1 — Happy path
Customer alice orders 2x PROD-001 + 1x PROD-002. Stock is available, payment succeeds.

```
ORDER_CREATED → AWAITING_INVENTORY → AWAITING_PAYMENT → COMPLETED
orders.status = CONFIRMED
```

### Scenario 2 — Insufficient inventory
Customer bob orders 10x PROD-003 (only 5 in stock). Inventory reservation fails immediately.

```
ORDER_CREATED → AWAITING_INVENTORY → FAILED
orders.status = FAILED
```

### Scenario 3 — Payment failure with retries and compensation
Customer charlie's payment keeps failing. Saga retries twice with DB-native delays (500ms, 1000ms). After max retries it publishes `RELEASE_INVENTORY` to undo the stock reservation.

```
ORDER_CREATED → AWAITING_INVENTORY → AWAITING_PAYMENT
  → retry 1 (500ms) → retry 2 (1000ms)
  → COMPENSATING_INVENTORY → COMPENSATED
orders.status = FAILED
```

Retry delays use the `deliver_after` column in the outbox table — no `setTimeout`, survives process restarts.

---

## Key design decisions

**Why Transactional Outbox?**
Writing to the domain table and the outbox in the same transaction guarantees the event is never lost. If the process crashes before the relay publishes, the outbox row stays `PENDING` and is picked up on restart.

**Why FOR UPDATE SKIP LOCKED?**
Prevents two relay instances from picking up the same outbox row simultaneously.

**Why processed_events?**
Kafka guarantees at-least-once delivery. If a message is re-delivered after a crash, the idempotency check prevents it from being processed twice.

**Why a separate database per service?**
Services cannot directly query each other's tables. All communication goes through Kafka events, which enforces true service isolation.
