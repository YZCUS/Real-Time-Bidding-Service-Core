# Real-Time Bidding Service Core

A high-performance RTB (Real-Time Bidding) service built with Go, featuring:

- **10k+ QPS** throughput using Goroutines and Channels
- **Atomic budget enforcement** with Redis Lua scripts
- **gRPC streaming interface** for low-latency bidding

## Architecture

```
                    ┌─────────────────────────────────┐
                    │         Ad Exchange             │
                    └───────────────┬─────────────────┘
                                    │ gRPC Stream
                    ┌───────────────▼─────────────────┐
                    │       BiddingService            │
                    │    (StreamBids - Bidirectional) │
                    └───────────────┬─────────────────┘
                                    │
        ┌───────────────────────────┼───────────────────────────┐
        │                           │                           │
┌───────▼───────┐          ┌────────▼────────┐         ┌────────▼────────┐
│  Worker Pool  │          │  Worker Pool    │         │  Worker Pool    │
│  (Goroutine)  │          │  (Goroutine)    │         │  (Goroutine)    │
└───────┬───────┘          └────────┬────────┘         └────────┬────────┘
        │                           │                           │
        └───────────────────────────┼───────────────────────────┘
                                    │ Channel
                    ┌───────────────▼─────────────────┐
                    │        Budget Limiter           │
                    │     (Lua Script - Atomic)       │
                    └───────────────┬─────────────────┘
                                    │
                    ┌───────────────▼─────────────────┐
                    │            Redis                │
                    └─────────────────────────────────┘
```

## Project Structure

```
├── cmd/server/main.go           # Entry point
├── internal/
│   ├── bidprocessor/
│   │   ├── processor.go         # Worker pool implementation
│   │   └── processor_test.go    # Benchmarks included
│   ├── budgetlimiter/
│   │   ├── limiter.go           # Redis Lua budget enforcement
│   │   ├── scripts.go           # Lua scripts
│   │   └── limiter_test.go      # Concurrent tests
│   ├── proto/bidding/
│   │   └── bidding.go           # Proto message types
│   └── server/
│       └── server.go            # gRPC server implementation
├── proto/bidding/bidding.proto  # gRPC service definition
├── docker-compose.yml           # Redis container
├── Makefile
└── go.mod
```

## Quick Start

```bash
# Start Redis
make docker-up

# Run server
go run cmd/server/main.go

# Run tests
make test

# Run benchmarks
make bench
```

## Key Features

### 1. High-Concurrency Bid Processing (10k+ QPS)

- **Worker Pool**: 100 goroutines processing bids concurrently
- **Buffered Channel**: 10,000 request queue for non-blocking submission
- **Non-blocking API**: `Submit()` returns immediately with response channel

```go
processor := bidprocessor.New(budget, bidprocessor.DefaultConfig())
processor.Start()

responseCh := processor.Submit(bidRequest)  // Non-blocking
response := <-responseCh                     // Wait for result
```

### 2. Distributed Rate Limiter (Redis Lua)

Atomic budget deduction across multiple service instances:

```lua
-- Atomic budget check and deduction
local current = redis.call('GET', KEYS[1])
if current >= cost then
    redis.call('SET', KEYS[1], current - cost)
    return remaining
else
    return -1  -- Insufficient budget
end
```

### 3. gRPC Streaming Interface

Bidirectional streaming for real-time communication:

```protobuf
service BiddingService {
  rpc StreamBids(stream BidRequest) returns (stream BidResponse);
}
```

## Testing

```bash
# Unit tests with coverage
go test ./... -v -cover

# Concurrent budget deduction test
go test ./internal/budgetlimiter -run TestLimiter_DeductBudget_Concurrent

# Benchmark throughput
go test ./internal/bidprocessor -bench=BenchmarkProcessor_Submit -benchtime=5s
```

## Configuration

| Env Variable | Default | Description |
|-------------|---------|-------------|
| `REDIS_ADDR` | `localhost:6380` | Redis connection |
| `GRPC_PORT` | `50051` | gRPC server port |
| `HTTP_PORT` | `8080` | HTTP server port (health/stats) |

## License

MIT
