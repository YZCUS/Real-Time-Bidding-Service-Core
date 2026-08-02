# Real-Time Bidding Service Core

A compact Go service that demonstrates three backend engineering concerns in one
repeatable flow:

- a bounded worker pool with load shedding and request deadlines;
- atomic, TTL-preserving budget authorization by immediate Redis deduction;
- a real bidirectional gRPC API with HTTP readiness and runtime statistics.

The repository is intentionally small enough to explain in an interview. It is
an interview-sized RTB core, not a complete production ad exchange.

## Architecture

```text
demo client
    │
    │ bidirectional gRPC stream
    ▼
BiddingService ──► bounded worker pool ──► Redis Lua hard-cap deduction
    │                         │
    └── unary budget RPCs     └── processed / success / dropped metrics
                                      │
                                      ▼
                              HTTP /health and /stats
```

The stream has one receiver and one sender. Receiving and bid work may overlap,
but responses are sent in request order by one goroutine. That keeps gRPC stream
writes safe at the cost of possible head-of-line blocking behind a slow request.
Redis performs each check-and-deduct operation atomically.

## Five-minute quick start

Prerequisites: Go 1.21+, Docker with Compose, and ports `50051`, `8080`, and
`6380` available.

The runtime and demo do not need protobuf tooling. Regenerating the checked-in
stubs with `make proto` additionally requires `protoc`; the Go generator
versions are installed locally and pinned by the Makefile.

Terminal 1:

```bash
make run
```

`make run` starts Redis, waits until it is healthy, and then starts the gRPC and
HTTP servers.

Terminal 2:

```bash
make demo
```

The demo resets advertiser `adv-001` to a 220-cent budget, sends three fixed
requests with a `$1.00` floor, and verifies:

- two `$1.10` bids are accepted;
- the third bid is rejected for insufficient budget;
- the remaining budget is zero;
- the `/stats` changes match the three requests.

The client sends the first two requests before reading either response, then
sends the third after those two deductions complete. This proves multiple
in-flight stream requests while keeping the third rejection deterministic. It
compares statistics before and after the run, so use a dedicated local instance
where unrelated traffic cannot change the shared metrics.

Optional checks:

```bash
curl http://127.0.0.1:8080/health
curl http://127.0.0.1:8080/stats
```

Stop the foreground server with `Ctrl+C`, then stop Redis with
`make docker-down`.

See [docs/INTERVIEW_DEMO.md](docs/INTERVIEW_DEMO.md) for a ready-to-present
walkthrough and honest scope boundaries.

## API

The protobuf contract is in
[`proto/bidding/bidding.proto`](proto/bidding/bidding.proto):

```protobuf
service BiddingService {
  rpc StreamBids(stream BidRequest) returns (stream BidResponse);
  rpc SetBudget(SetBudgetRequest) returns (SetBudgetResponse);
  rpc GetBudget(GetBudgetRequest) returns (GetBudgetResponse);
}
```

Unary management failures use gRPC status codes; the stream keeps a per-bid
`error` field so one rejected bid does not terminate the whole stream. The
checked-in Go stubs live under `internal/` for this service and demo client;
external consumers should generate their own client from the source proto.

For this demo, budgets are integer cents and `floor_price` / `bid_price` are
dollar values for one simulated auction. A budget-approved response immediately
deducts the amount and uses the existing `won` field as a simplified
simulated-win flag. A production RTB system would create an idempotent hold at
bid time and settle or release it only after a separate auction-result event.

## Correctness guarantees

- **No overspend under concurrency:** Redis executes check and deduction as one
  Lua operation.
- **Exact money arithmetic:** Redis integer commands perform the subtraction;
  Lua only checks the sign and returns the exact remainder as a string.
- **TTL preservation:** deductions do not remove an existing campaign expiry.
- **No late charge after a queue timeout:** the request deadline travels with
  the queued job.
- **No automatic replay of deductions:** the runtime Redis client disables
  transparent retries because the deduction script is not idempotent.
- **Safe shutdown:** new submissions are rejected once shutdown starts, and
  stopping more than once is safe.
- **Bounded pressure:** a full queue returns `queue full` instead of growing
  memory without limit; oversized gRPC requests and identifier fields are
  rejected before they can occupy that queue.
- **Serialized stream writes:** only one goroutine sends responses on a given
  gRPC stream.

## Development

```bash
# Unit and Redis-backed integration tests
make test

# Concurrency verification
make test-race

# Tests plus static analysis
make verify

# Reproducible benchmark (quote the result from the machine you ran it on)
make bench

# Regenerate checked-in protobuf code with pinned local tools
make proto

# Verify generated code is current
make proto-check
```

The project deliberately does not publish a fixed QPS claim. Throughput depends
on the host, Redis latency, worker count, and benchmark setup; `make bench`
provides reproducible evidence for the current environment.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `REDIS_ADDR` | `127.0.0.1:6380` | Redis endpoint |
| `LISTEN_ADDR` | `127.0.0.1` | Local bind address |
| `GRPC_PORT` | `50051` | gRPC port |
| `HTTP_PORT` | `8080` | HTTP health/stats port |

The local-only default avoids exposing unauthenticated demo endpoints to
the network.

## Production boundaries

Before production use, add authenticated/TLS endpoints, request idempotency
receipts, auction-result settlement/refunds, pacing, durable event delivery,
multi-advertiser targeting, tracing, and Redis HA. The current runtime is
fail-closed: if Redis cannot authorize the deduction, the service does not bid.
Disabling transparent Redis retries prevents hidden command replay, but duplicate
request IDs and commit-unknown network failures still require those receipts.

## Project layout

```text
cmd/server/                  API process and graceful shutdown
cmd/demo/                    deterministic interview client
internal/bidprocessor/       worker pool and lifecycle
internal/budgetlimiter/      Redis budget invariant
internal/server/             gRPC service implementation
internal/proto/bidding/      generated protobuf and gRPC code
proto/bidding/               source protobuf contract
docs/INTERVIEW_DEMO.md       interview walkthrough and talk track
```
