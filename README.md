# Binance → Redpanda → ClickHouse mini-pipeline

Streams live Binance spot trade events into a Redpanda topic and ingests into ClickHouse.

## Architecture (ASCII)

[Binance WebSocket]
       |
       v
[Producer (Python)]
   produces to
[Redpanda (Kafka API)]
   ├─ Console UI (http://localhost:8080)
   └─ ClickHouse Kafka ENGINE table (kafka_trades_btcusdt)
           |
           v
  Materialized View (mv_trades_btcusdt)
           |
           v
   MergeTree table (trades_btcusdt)

## Files
- `docker-compose.yml` – orchestration for Redpanda, Console, ClickHouse, Producer.
- `producer/` – Python producer that connects to Binance WebSocket and publishes JSON to Redpanda.
- `clickhouse/init/01_kafka_trades.sql` – ClickHouse Kafka table + Materialized View + MergeTree table.
- `README.md` (this file).

## Quick start (local)
Requirements:
- Docker & Docker Compose (Compose V2 recommended)

Run:

```bash
git clone <this-repo>
cd binance-redpanda-clickhouse
docker compose up -d --build
