# Low-Latency Crypto Price Aggregator

Go service that consumes Binance `bookTicker` WebSocket updates, calculates mid-price and spread, stores the latest snapshot in Redis, and exposes a gRPC API for downstream consumers.

## MVP Features

- Binance Spot WebSocket ingestion using combined `bookTicker` streams
- Mid-price and spread calculation per configured symbol
- Latest snapshot persistence in Redis
- gRPC endpoints:
  - `GetMidPrice(symbol)`
  - `GetSpread(symbol)`
  - `HealthCheck()`
- Reconnect loop with backoff for WebSocket interruptions

## Project Layout

```text
.
├── cmd/server
├── gen
├── internal
│   ├── config
│   ├── domain
│   ├── grpcserver
│   ├── market
│   └── store
└── proto
```

## Requirements

- Go 1.24+
- `protoc`
- `protoc-gen-go`
- `protoc-gen-go-grpc`
- Redis

## Local Run

1. Copy `.env.example` to `.env` if you want to customize defaults.
2. Start Redis:

```bash
redis-server
```

3. Install proto plugins once:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

4. Generate protobuf stubs:

```bash
make proto
```

5. Fetch modules and run:

```bash
make tidy
make run
```

## Example Calls

```bash
grpcurl -plaintext -d '{"symbol":"btcusdt"}' localhost:50051 priceaggregator.v1.PriceAggregatorService/GetMidPrice
grpcurl -plaintext -d '{"symbol":"btcusdt"}' localhost:50051 priceaggregator.v1.PriceAggregatorService/GetSpread
grpcurl -plaintext -d '{}' localhost:50051 priceaggregator.v1.PriceAggregatorService/HealthCheck
```

## Redis Shape

Snapshots are stored as JSON under keys like `price:btcusdt`:

```json
{
  "symbol": "btcusdt",
  "exchange": "binance",
  "bid": 67432.12,
  "ask": 67432.13,
  "mid_price": 67432.125,
  "spread_abs": 0.01,
  "spread_bps": 0.001,
  "observed_at_unix_ms": 1710000000000,
  "received_at_unix_ms": 1710000000004
}
```

## Notes

- This is intentionally scoped as a fast MVP for pricing-system interviews and portfolio demos.
- Configure `SYMBOLS` with only the pairs you want to track to keep the stream lightweight.
