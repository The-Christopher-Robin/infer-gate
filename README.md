# InferGate

InferGate is a Rust gateway for high-throughput inference traffic. It exposes gRPC and REST entry points, routes requests across backend replicas, applies per-key rate limits, records request analytics, and exports Prometheus metrics.

## Stack

- Rust, tonic, axum
- gRPC unary, response streaming, and bidirectional streaming
- Redis token buckets
- ClickHouse request analytics
- Prometheus and Grafana
- Docker Compose and Kubernetes

## Run locally

Start the full stack:

```bash
docker compose up --build
```

Send a REST request:

```bash
curl -s http://127.0.0.1:8080/v1/infer \
  -H 'content-type: application/json' \
  -H 'x-api-key: local-dev-key' \
  -d '{"request_id":"demo-1","model":"demo-small","input":"route this request","max_tokens":32}'
```

Check metrics:

```bash
curl -s http://127.0.0.1:8080/metrics
```

Run the local load probe:

```bash
cargo run --bin load_probe
```

Run the gRPC client:

```bash
cargo run --bin grpc_client
```

## Develop

Local Rust builds require the protobuf compiler (`protoc`) because the gRPC bindings are generated during `cargo build`.

Run infrastructure only:

```bash
docker compose up redis clickhouse prometheus grafana
```

Start two local backends:

```bash
BACKEND_ID=local-a BACKEND_ADDR=127.0.0.1:5101 cargo run --bin mock_backend
BACKEND_ID=local-b BACKEND_ADDR=127.0.0.1:5102 cargo run --bin mock_backend
```

Start the gateway:

```bash
API_KEYS=local-dev-key \
BACKENDS=local-a=http://127.0.0.1:5101,local-b=http://127.0.0.1:5102 \
REDIS_URL=redis://127.0.0.1:6379 \
CLICKHOUSE_URL=http://127.0.0.1:8123 \
cargo run --bin infer-gate
```

Run tests:

```bash
cargo test
```

## Architecture

Clients call either REST `/v1/infer` or the gRPC `Generate`, `GenerateStream`, and `GenerateBidi` methods. The gateway validates `x-api-key`, checks a Redis token bucket, selects a backend using rendezvous hashing, forwards the request over gRPC, writes a ClickHouse event row, and updates Prometheus counters and latency histograms.

The Docker setup includes two mock backends so routing and streaming can be tested without external services. Kubernetes manifests run the gateway with three replicas, readiness checks, Prometheus scrape annotations, and an HPA targeting CPU utilization.

## Useful queries

```sql
SELECT backend, status, count(), quantile(0.99)(latency_ms)
FROM infergate.request_events
GROUP BY backend, status
ORDER BY backend, status;
```
