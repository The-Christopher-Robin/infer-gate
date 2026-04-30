CREATE DATABASE IF NOT EXISTS infergate;

CREATE TABLE IF NOT EXISTS infergate.request_events
(
    ts DateTime64(3) DEFAULT now64(3),
    request_id String,
    api_key_hash String,
    model LowCardinality(String),
    backend LowCardinality(String),
    status LowCardinality(String),
    latency_ms UInt64,
    tokens UInt32
)
ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (model, backend, ts);
