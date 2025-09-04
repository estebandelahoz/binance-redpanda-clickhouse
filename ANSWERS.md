# Technical Challenge – Theoretical Answers

## 1. Data-Quality & Testing

### Detecting duplicates
- Each Binance trade event has a unique `trade_id (t)`.
- In the **producer**, we could maintain a small in-memory LRU cache of recently seen IDs to avoid re-publishing duplicates.
- In **ClickHouse**, we can:
  - Use a `ReplacingMergeTree` keyed by `(symbol, trade_id)`, so if duplicates arrive they collapse during merges.
  - Or query with `DISTINCT` when analyzing.

### Handling null fields
- Binance usually provides all fields, but if malformed or synthetic records appear, we filter them out at ingestion:
  - Add a `WHERE` clause in the Materialized View to skip rows with `NULL` (e.g. `WHERE s IS NOT NULL AND p IS NOT NULL`).
  - This ensures that only complete records reach the final MergeTree table.

### Testing strategy
- **Unit tests** for the producer: mock WebSocket messages (valid, duplicate, null fields) and assert that only clean messages are published.
- **Integration tests**: run Redpanda + ClickHouse locally in Docker, publish synthetic “bad” JSONs to a test topic, and verify that:
  - Duplicates are not stored twice.
  - Rows with null/invalid fields are discarded.
- Synthetic data examples:
  - Duplicate trade IDs.
  - `null` in `price` or `quantity`.
  - Malformed JSON strings.

---

## 2. ClickHouse Materialized Views

### Lessons learned
- The **Kafka table engine** acts like a consumer group inside ClickHouse.  
  - It requires a `kafka_group_name` to track offsets.  
  - Changing the group name replays the topic from the earliest offset (if available).
- The **Materialized View** decouples raw ingestion from storage:
  - It casts fields (`String → Decimal`), normalizes timestamps, and filters out bad data before persisting.
  - It provides near–real-time ingestion with low latency.
- **Pros**:
  - Simple, no external consumer needed.
  - Good for real-time dashboards and analytics.
- **Cons**:
  - Less fine-grained control compared to a dedicated consumer service.
  - If ClickHouse is down, ingestion pauses until it’s back; retention settings in Redpanda must be tuned.

---

## Architecture & Quality Checkpoints

### End-to-end Flow

```text
[Binance WebSocket Stream]
          |
          v
   [Producer (Python)]
       - connects via WS
       - serializes JSON
       - publishes to Kafka topic
          |
          v
   [Redpanda Broker]
       - topic: trades.btcusdt
       - retention & durability
          |
          v
   [ClickHouse Kafka Table]
       - raw ingestion (JSONEachRow)
          |
          v
   [Materialized View]
       - cast fields, filter nulls
       - deduplicate by trade_id
          |
          v
   [MergeTree Table]
       - partition: toYYYYMM(ts)
       - order by: (symbol, ts, trade_id)
       - durable storage, analytics ready


### Quality Checkpoints

**Producer**
- Drops malformed WebSocket messages before sending.  
- Can filter duplicates in-memory (using `trade_id`).  

**Materialized View**
- Enforces schema and type casting.  
- Filters out null or invalid fields.  

**MergeTree Schema**
- Partitioned by `toYYYYMM(ts)` for efficient pruning.  
- Ordered by `(symbol, ts, trade_id)` for fast queries and deduplication.  
- Durable storage optimized for analytics.  