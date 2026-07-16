# Design Documentation

This document describes the architectural, data modeling, and process design decisions for the food-delivery order-monitoring backend.

---

## Architecture Diagram

```
+-----------------------------------------------------------------------------------+
|                              SIMULATOR COMPONENT                                  |
|                                                                                   |
|  +------------------------+                     XADD                              |
|  |  Order Event Generator |  ------------------------------------------+          |
|  |    (cmd/generator)     |                                            |          |
|  +------------------------+                                            |          |
+------------------------------------------------------------------------|----------+
                                                                         v
+-----------------------------------------------------------------------------------+
|                              STREAM TRANSPORT (REDIS)                             |
|                                                                                   |
|  +------------------------------------------------------------------------------+ |
|  |                              Redis Stream                                    | |
|  |                             "order_events"                                   | |
|  +------------------------------------------------------------------------------+ |
+------------------------------------------------------------------------|----------+
                                                                         |
                                    XREADGROUP                           |
                         +-----------------------+                       |
                         |                       |                       |
                         v                       v                       v
+-----------------------------------------------------------------------------------+
|                              BACKEND MONITOR SERVICE                              |
|                                                                                   |
|  +-------------------------+  +-------------------------+  +--------------------+ |
|  |     Consumer Worker 1   |  |     Consumer Worker 2   |  |  Consumer Worker N | |
|  +------------+------------+  +------------+------------+  +---------+----------+ |
|               |                            |                             |        |
|               +----------------------------+-----------------------------+        |
|                                            |                                      |
|                                            v Tx + pg_advisory_xact_lock           |
|                               +-------------------------+                         |
|                               |       PostgreSQL        |                         |
|                               |         Database        |                         |
|                               +------------+------------+                         |
|                                            ^                                      |
|                                            | Read Queries                         |
|                               +------------+------------+                         |
|                               |     HTTP API Server     |                         |
|                               |      (cmd/backend)      |                         |
|                               +------------+------------+                         |
+--------------------------------------------|--------------------------------------+
                                             ^
                                             | GET /orders
                                             |
                                        [API Client]
```

---

## Technology Choice Justifications

1. **Go for Backend and Generator**: Building both components in Go within a single module simplifies compilation, code review, and setup. It also allows sharing event structs between the publisher and the consumer directly, eliminating serialization discrepancies.
2. **Redis Streams as Transport**: 
   - **At-least-once Delivery**: Built-in tracking of delivered but unacknowledged messages (pending list) guarantees that if a backend worker crashes in the middle of processing, the message is not lost and will be processed again upon restart.
   - **Consumer Groups**: Enables horizontal scaling. We can run multiple consumer workers (in-process or across separate container replicas) that read from the same stream, and Redis will automatically distribute messages across the workers.
   - **Lightweight & Self-contained**: Extremely fast and requires far fewer resources than Apache Kafka, while providing more robust event-driven reliability than HTTP push webhooks or in-memory Go channels (which would lose data if the service restarted).
3. **PostgreSQL & Explicit pgx**: PostgreSQL provides strong ACID guarantees, JSONB support for order items, and flexible indexing. Using `pgx` directly instead of an ORM keeps the SQL queries clear, explicit, and easy to optimize or debug.
4. **Standard Routing (Go 1.22+)**: Using standard library net/http routing avoids large third-party framework dependencies, keeping the application fast, compile-safe, and future-proof.

---

## Data Model

### `orders` Table (Postgres)

Stores the current reconciled state of every order.

| Column | Type | Constraints | Description |
|---|---|---|---|
| `order_id` | `VARCHAR(64)` | `PRIMARY KEY` | Unique ID of the order |
| `customer_id` | `VARCHAR(255)` | `NULL` | ID of the customer (nullable for out-of-order placeholder) |
| `restaurant_id` | `VARCHAR(255)` | `NULL` | ID of the restaurant (nullable for out-of-order placeholder) |
| `items` | `JSONB` | `NOT NULL DEFAULT '[]'` | List of items, e.g., `[{"itemId":"pizza","qty":2}]` |
| `status` | `VARCHAR(50)` | `NOT NULL` | Order status (`Received`, `Preparing`, `Complete`, `Cancelled`) |
| `last_event_id` | `VARCHAR(64)` | `NOT NULL` | ID of the last event applied to this row (used for trace tracking) |
| `last_updated` | `TIMESTAMPTZ` | `NOT NULL` | The RFC3339 event timestamp of the latest applied event |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | The database record creation time |
| `version` | `INTEGER` | `NOT NULL DEFAULT 1` | Incremented with every valid update for concurrency tracking |
| `is_placeholder` | `BOOLEAN` | `NOT NULL DEFAULT FALSE` | Flag indicating if this is an unreconciled out-of-order record |

**Indexes**:
- `idx_orders_status`: B-Tree index on `status` to optimize API filtering.
- `idx_orders_last_updated`: B-Tree index on `last_updated` to optimize sorting and cursor-based pagination.

### `processed_events` Table (Postgres)

Maintains a ledger of all processed event IDs to guarantee global idempotency.

| Column | Type | Constraints | Description |
|---|---|---|---|
| `event_id` | `VARCHAR(64)` | `PRIMARY KEY` | The UUID of the processed event |
| `processed_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Timestamp when the event was processed |

---

## Design Considerations & Solutions

### 1. Out-of-Order Events

* **Problem**: In an event-driven system, update events (`order.update.status` or `order.update.items`) can arrive before the corresponding create event (`order.create`) due to network delays or partition processing.
* **Solution**: We implement **Placeholder Rows with Reconcile-on-Arrival**.
  - If an update event arrives for an order ID that does not exist in the database, the backend creates a placeholder order row:
    - `is_placeholder` is set to `TRUE`.
    - `customer_id` and `restaurant_id` are set to empty/null.
    - Status or items are populated from the update event's details.
    - `last_updated` is set to the event's timestamp.
  - When the delayed `order.create` event eventually arrives:
    - The backend detects that the order row exists but has `is_placeholder = TRUE`.
    - It updates `customer_id` and `restaurant_id` from the create payload, setting `is_placeholder = FALSE`.
    - It applies the create event's status (`Received`) and items *only if* the create event's timestamp is newer than `last_updated` (which is rare, as updates usually have newer timestamps). If the placeholder's `last_updated` is newer, the status and items are left untouched (Last-Write-Wins), but the customer/restaurant fields are successfully populated.
* **Alternative Considered**: *Pending Updates Buffer*. We could buffer out-of-order updates in-memory or in a temporary table until the create event arrives.
  - *Trade-off*: Creating placeholders directly in the primary `orders` table is far simpler, allows database row-level locking to manage concurrency naturally, and lets API users query the status of orders even if their create events are slightly delayed (albeit without customer/restaurant names).

### 2. Concurrency Correctness

* **Problem**: Multiple events for the same order could be processed concurrently by different consumer workers, causing race conditions (e.g., status changes overwriting each other out of order).
* **Solution**: **PostgreSQL Advisory locks + Last-Write-Wins (LWW)**.
  - **Transaction-scoped Advisory Locks**: Before reading or modifying an order, the consumer begins a Postgres transaction and executes:
    ```sql
    SELECT pg_advisory_xact_lock(hashtext($1))
    ```
    This locks the logical `order_id` string. If another worker is processing an event for the same order, it will block until this transaction commits or rolls back. This handles the "row does not exist yet" case perfectly (which standard `SELECT FOR UPDATE` cannot do, as it only locks existing rows).
  - **Last-Write-Wins**: Once the lock is acquired, we query the order. If the event's timestamp is older than or equal to the order's `last_updated` timestamp, the update is ignored. This guarantees that older events arriving late do not overwrite newer state changes.

### 3. Duplicates / Idempotency

* **Problem**: Network retries or consumer group restarts can cause the same event to be delivered multiple times.
* **Solution**: **Global Deduplication Ledger**.
  - Every event has a unique `eventId` UUID.
  - Within the database transaction, before doing any processing, we attempt to insert the event ID into the `processed_events` table:
    ```sql
    INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING
    ```
  - We check the rows affected. If it returns `0`, we know this event has already been processed. The transaction is committed as a no-op, and we ACK the message in Redis to prevent further deliveries.

### 4. Status Transition Rules

* **State Machine Rules**:
  - `Received` -> `Preparing` -> `Complete`
  - `Cancelled` is reachable from either `Received` or `Preparing`.
  - `Complete` and `Cancelled` are terminal states (no transitions out of them are allowed).
  - The transition state machine is defined in [internal/orderstate/state_machine.go](internal/orderstate/state_machine.go).
  - If a transition fails the validation check, the event is rejected, a warning is logged, and the message is ACKed in Redis (since it's a logical rejection, retrying it will never make it valid, so we must not block the queue).

### 5. Throughput & Horizontal Scalability

* **Scaling Consumers**:
  - The Redis stream consumer group divides the stream partition logically. By running multiple consumer worker loops (controlled by the `CONSUMER_CONCURRENCY` variable or by launching multiple container replicas of the backend service), messages are processed in parallel.
* **System Bottlenecks at High Scale**:
  - The main bottleneck is database writes (specifically, locks and transactions on the `orders` and `processed_events` tables).
  - **How to address this**:
    1. **Batching Updates**: Instead of writing one event at a time, we could pool incoming events in the consumer and write them in batches (e.g. using `COPY` or multi-row insert statements) to decrease database roundtrips.
    2. **Hash Partitioning (Sharding)**: Partition the `orders` table across database nodes using a hash of the `order_id`. This distributes the write load across multiple database servers.
    3. **Key-based Partitioning at the Transport level**: By publishing events to multiple Redis streams based on a hash of the `order_id` (similar to Kafka partitions) and allocating specific consumer groups to specific streams, we can guarantee that all events for a single order are processed by the same worker sequentially. This reduces concurrency lock contention entirely!

### 6. "Latest" Guarantees for the List API

* **Consistency**: The API reads directly from the Postgres database. Because we use transactions and write-committed isolation, the `GET /orders` endpoint always returns the latest committed state of every order.
* **Stable Pagination**: We use base64-encoded cursor-based pagination (`limit` + `cursor`). The cursor embeds `(last_updated, order_id)`.
  - Unlike offset-based pagination (`LIMIT 10 OFFSET 20`), which drifts and skip/dupe items if new orders are inserted while paging, cursor-based pagination is completely immune to writes. It simply retrieves items older or newer than the cursor anchor.

---

### 7. Lessons Learned (Simulation Bug & Verification)

During development, a critical bug was found in the event generator where the simulator became permanently stuck emitting only out-of-order update events for nonexistent orders, causing all database records to remain indefinitely as placeholders (`isPlaceholder = true`). This happened because the generator's `activeOrders` list started empty, and the out-of-order event branch immediately triggered a `continue` whenever `activeOrders` was empty, starving the `order.create` branch and preventing any order creation. The fix was twofold: the out-of-order branch was decoupled to fire strictly on its 5% random probability, and the normal event branch was updated to explicitly force an `order.create` event when `activeOrders` is empty to bootstrap the simulation. Interestingly, because the unit tests mocked the database and tested the out-of-order and create pathways in isolation, this logical lock-up was only caught through manual structured log inspection during system-wide verification. This underscores the value of end-to-end telemetry and manual log reviews, as isolated unit tests are often blind to cyclical dependency bugs in state simulators.

