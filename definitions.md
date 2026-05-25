# Snapshot-Driven Order Book Reconstruction Architecture

## Objective

Implement a distributed snapshot-driven order book reconstruction pipeline using:

* QuestDB as the event source
* Snapshot workers distributed by ticker
* Incremental reconstruction from previous snapshots
* Periodic snapshot persistence
* No realtime dependency (Kafka/Flink optional)

The system must support:

* Historical replay
* Hourly snapshots
* Distributed processing
* Efficient book reconstruction
* Scalability for large market datasets

---

# High-Level Architecture

```text
QuestDB (event log)
        ↓
Snapshot Coordinator
        ↓
Distributed Workers
(partitioned by ticker)
        ↓
Book Reconstruction Engine
        ↓
Snapshot Store
```

---

# Core Concepts

## Source of Truth

The source of truth is the immutable event log stored in QuestDB.

The order book itself is NOT persisted continuously.

Books are reconstructed from events.

---

# Event Model

The system assumes the following event types:

| Event Type | Description           |
| ---------- | --------------------- |
| ADD        | Add new order         |
| UPDATE     | Modify existing order |
| CANCEL     | Remove order          |
| TRADE      | Partial or full fill  |

---

# QuestDB Event Table

Suggested schema:

```sql
CREATE TABLE offers (
    ts TIMESTAMP,
    ticker SYMBOL,
    order_id SYMBOL,
    operation SYMBOL,
    side SYMBOL,
    price DOUBLE,
    qty LONG
) TIMESTAMP(ts)
PARTITION BY DAY;
```

---

# Recommended Indexing Strategy

QuestDB recommendations:

* SYMBOL for ticker
* SYMBOL for order_id
* Timestamp partitioning
* Ordered append-only ingestion

---

# Event Semantics

## ADD

Adds a new order to the book.

Example:

```json
{
  "operation": "ADD",
  "ticker": "PETR4",
  "order_id": "A1",
  "side": "BID",
  "price": 29.95,
  "qty": 1000
}
```

---

## CANCEL

Removes the order from the book.

Example:

```json
{
  "operation": "CANCEL",
  "order_id": "A1"
}
```

---

## UPDATE

Changes price and/or quantity.

Implementation recommendation:

* Remove previous order state
* Reinsert updated order

---

## TRADE

Reduces quantity from existing order.

If qty becomes zero:

* remove order

---

# Order Book Internal Structure

Each worker reconstructs books independently.

Suggested in-memory structure:

```text
OrderBook
 ├── bids
 ├── asks
 └── ordersById
```

---

# Recommended Data Structures

## bids

Descending price order.

Suggested structure:

```text
TreeMap<Price, AggregatedLevel>
```

Descending comparator.

---

## asks

Ascending price order.

Suggested structure:

```text
TreeMap<Price, AggregatedLevel>
```

Ascending comparator.

---

## ordersById

Required for:

* CANCEL
* UPDATE
* TRADE

Suggested structure:

```text
HashMap<OrderId, Order>
```

---

# Book Reconstruction Algorithm

## Core Principle

Books are reconstructed by replaying events sequentially.

Pseudo algorithm:

```text
for event in chronological order:
    apply(event)
```

---

# Reconstruction Steps

## 1. Load Previous Snapshot

Worker loads latest snapshot before target timestamp.

Example:

```text
Target Snapshot: 10:00

Load:
09:00 snapshot
```

---

## 2. Query Incremental Events

Example SQL:

```sql
SELECT *
FROM offers
WHERE ticker = $ticker
  AND ts > $previous_snapshot_ts
  AND ts <= $target_snapshot_ts
ORDER BY ts;
```

---

## 3. Replay Events

Apply all events sequentially.

Operations mutate:

* bids
* asks
* ordersById

---

## 4. Generate Snapshot

Serialize current book state.

---

## 5. Persist Snapshot

Store snapshot for future incremental reconstruction.

---

# Snapshot Strategy

## Important Rule

DO NOT reconstruct from the beginning of history.

Always reconstruct incrementally.

---

# Snapshot Frequency

Recommended:

| Frequency | Use Case             |
| --------- | -------------------- |
| 1 minute  | Intraday analytics   |
| 5 minutes | Medium-frequency     |
| 1 hour    | Historical analytics |
| Daily     | Long-term archive    |

---

# Snapshot Storage Model

Suggested schema:

```json
{
  "ticker": "PETR4",
  "snapshot_ts": "2026-05-23T10:00:00Z",

  "bids": [
    [29.95, 10000],
    [29.94, 5000]
  ],

  "asks": [
    [30.00, 8000],
    [30.01, 2000]
  ]
}
```

---

# Snapshot Compression Strategy

Recommended:

* store aggregated levels only
* not individual orders

This reduces:

* memory
* serialization overhead
* storage costs

---

# Distributed Processing Strategy

## Partitioning Key

Workers must be partitioned by ticker.

Example:

```text
Worker 1:
  PETR4
  VALE3

Worker 2:
  ITUB4
  BBDC4
```

---

# Why Ticker Partitioning Works

Books are independent per ticker.

No synchronization between workers required.

This enables:

* horizontal scalability
* deterministic reconstruction
* parallel replay

---

# Worker Responsibilities

Each worker:

1. Receives assigned tickers
2. Loads latest snapshot
3. Queries QuestDB deltas
4. Reconstructs book
5. Persists new snapshot

---

# Snapshot Coordinator

The coordinator is responsible for:

* scheduling snapshot windows
* assigning ticker partitions
* retry handling
* monitoring worker health

---

# Recommended Execution Model

## Kubernetes CronJob

Recommended execution:

```text
Every hour:
    launch snapshot workers
```

---

# Suggested Processing Flow

```text
Scheduler
    ↓
Worker Assignment
    ↓
Load Previous Snapshot
    ↓
Load Incremental Events
    ↓
Replay Events
    ↓
Generate Snapshot
    ↓
Persist Snapshot
```

---

# Snapshot Persistence Options

Recommended formats:

| Format        | Recommendation      |
| ------------- | ------------------- |
| JSON          | simplest            |
| Parquet       | analytics optimized |
| Avro          | compact binary      |
| Delta/Iceberg | large-scale systems |

---

# Recommended Initial Implementation

Start simple:

* JSON snapshots
* local/object storage
* QuestDB as sole event source

Avoid premature complexity.

---

# Recommended Snapshot Store Layout

```text
snapshots/
    ticker=PETR4/
        2026-05-23/
            09-00.json
            10-00.json
```

---

# Replay Complexity

Without snapshots:

```text
O(total historical events)
```

With incremental snapshots:

```text
O(events inside window)
```

Critical optimization.

---

# Failure Recovery

If worker fails:

1. reload previous snapshot
2. replay same delta range
3. regenerate snapshot

Deterministic reconstruction guarantees consistency.

---

# Event Ordering Requirements

Events MUST be replayed ordered by:

```text
timestamp ASC
```

If same timestamp:

* sequence_id ASC

Strong recommendation:

* include exchange sequence number

---

# Recommended Additional Fields

Suggested production schema:

| Field       | Purpose                  |
| ----------- | ------------------------ |
| sequence_id | deterministic ordering   |
| exchange    | multi-market support     |
| symbol_type | equities/futures/options |
| trade_date  | partitioning             |
| source      | feed identification      |

---

# Scalability Expectations

Architecture scales well because:

* books are independent
* replay is embarrassingly parallel
* snapshots reduce replay cost

Expected scalability:

* thousands of tickers
* billions of events
* distributed workers

---

# Technologies Recommendation

| Layer          | Technology           |
| -------------- | -------------------- |
| Event Store    | QuestDB              |
| Compute        | Python / Rust / Java |
| Orchestration  | Kubernetes           |
| Scheduling     | CronJob / Airflow    |
| Snapshot Store | MinIO / S3           |
| Serialization  | JSON / Parquet       |

---

# Suggested Future Improvements

## Phase 1

* basic snapshot reconstruction

## Phase 2

* distributed workers

## Phase 3

* Parquet snapshots

## Phase 4

* Iceberg/Delta lakehouse

## Phase 5

* realtime incremental processing

---

# Important Architectural Principle

Persist:

* immutable events

Derive:

* books
* snapshots
* analytics

Books are transient state derived from the event log.