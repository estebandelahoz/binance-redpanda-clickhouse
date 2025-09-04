-- This file runs at ClickHouse container startup (docker-entrypoint-initdb.d)

-- 1) Kafka engine table reading from Redpanda
CREATE TABLE IF NOT EXISTS kafka_trades_btcusdt
(
    e String,
    E UInt64,
    s String,
    t UInt64,
    p String,
    q String,
    b UInt64,
    a UInt64,
    T UInt64,
    m UInt8,
    M UInt8
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'trades.btcusdt',
    kafka_group_name = 'ch_trades_consumer_btcusdt',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

-- 2) Final MergeTree table (partition by month, order by symbol/ts/trade_id)
CREATE TABLE IF NOT EXISTS trades_btcusdt
(
    ts DateTime64(3),
    symbol LowCardinality(String),
    trade_id UInt64,
    price Decimal(18,8),
    quantity Decimal(18,8),
    is_buyer_maker UInt8,
    buyer_order_id UInt64,
    seller_order_id UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (symbol, ts, trade_id)
SETTINGS index_granularity = 8192;

-- 3) Materialized view that transforms Kafka messages -> MergeTree
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_trades_btcusdt
TO trades_btcusdt AS
SELECT
    toDateTime64(T / 1000.0, 3) AS ts,
    s AS symbol,
    t AS trade_id,
    toDecimal64(p, 8) AS price,
    toDecimal64(q, 8) AS quantity,
    m AS is_buyer_maker,
    b AS buyer_order_id,
    a AS seller_order_id
FROM kafka_trades_btcusdt;
