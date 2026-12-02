# Live Sports Match Data Aggregator

A deterministic, PostgreSQL-backed live cricket match aggregator written in Go 1.22+ using standard `net/http` and `jackc/pgx/v5`. It ingests out-of-order and duplicate push webhooks from **Provider A**, polls **Provider B** sequentially, enforces monotonic state transitions in ACID transactions, and serves client read APIs from the configured primary provider.

## Project Structure

```text
live-sports-aggregator/
├── cmd/
│   ├── aggregator/main.go   # Aggregator HTTP server + Provider B polling worker
│   ├── provider-a/main.go   # Deterministic push scenario runner
│   └── provider-b/main.go   # Deterministic 5-step polling mock server
├── internal/
│   ├── config/              # Environment configuration
│   ├── domain/              # Normalized models, validation, and sentinel errors
│   ├── store/               # Transactional PostgreSQL repository
│   ├── ingest/              # Sequential Provider B poller
│   └── api/                 # Go 1.22+ net/http API handlers
├── migrations/
│   └── 001_init.sql         # Idempotent schema + match-1001 seed data
├── scripts/
│   └── demo.sh              # End-to-end deterministic demo script
├── tests/
│   └── integration_test.go  # Real-Postgres integration test suite
├── Dockerfile
├── docker-compose.yml
├── README.md
└── DESIGN.md
```

## Quick Start (Docker Compose)

Start PostgreSQL, Mock Provider B (`:8082`), and the Aggregator (`:8080`) with one command:

```bash
docker compose up --build -d
```

Run the deterministic Provider A push scenario (`d1`, `d2`, duplicate `d2`, out-of-order `d4` before `d3`, commentary revision `d5`, and score revision `d6`):

```bash
docker compose run --rm provider-a
```

Or run the full scripted walkthrough:

```bash
./scripts/demo.sh
```

Reset the PostgreSQL volume and restart from a clean slate:

```bash
docker compose down -v
docker compose up --build -d
```

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/sports_aggregator?sslmode=disable` | PostgreSQL connection string |
| `HTTP_ADDR` | `:8080` | Aggregator HTTP listen address |
| `PRIMARY_PROVIDER` | `provider-a` | Provider served on client read endpoints (`provider-a` or `provider-b`) |
| `PROVIDER_B_URL` | `http://localhost:8082` | Base URL for Provider B polling |
| `POLL_INTERVAL` | `2s` | Polling cadence (`0` disables background polling) |
| `AUTO_MIGRATE` | `true` | Apply `migrations/001_init.sql` automatically on startup |

## Running Integration Tests

### Locally (with Go 1.22+ and PostgreSQL running)

Ensure PostgreSQL is listening on `localhost:5432` with database `sports_aggregator` (or set `DATABASE_URL`):

```bash
go test -v ./tests/...
```

### Inside Docker (no local Go toolchain required)

With `postgres` running via `docker compose up -d postgres`:

```bash
docker run --rm --network live-sports-aggregator_default \
  -v "$(pwd)":/src -w /src \
  -e 'DATABASE_URL=postgres://postgres:postgres@postgres:5432/sports_aggregator?sslmode=disable' \
  golang:1.22-alpine go test -v ./...
```

## Client API Examples (`curl`)

### Health Check

```bash
curl -s http://localhost:8080/health
```

### List Matches

```bash
curl -s http://localhost:8080/matches
```

### Get Match Detail

Before the first snapshot arrives, `status` is `"scheduled"` and `score` is `null`:

```bash
curl -s http://localhost:8080/matches/match-1001
```

### Get Match Score

Returns `available: false` before the first snapshot arrives, and `status`, `innings`, `runs`, `wickets`, `overs`, `sequence`, and `revision` once available:

```bash
curl -s http://localhost:8080/matches/match-1001/score
```

### Get Ordered Commentary

```bash
curl -s http://localhost:8080/matches/match-1001/commentary
```

### Push a Webhook Event Manually (Provider A)

```bash
curl -i -X POST http://localhost:8080/webhooks/provider-a \
  -H 'Content-Type: application/json' \
  -d '{
    "provider": "provider-a",
    "deliveryId": "manual-1",
    "providerMatchId": "a-match-1001",
    "snapshot": {
      "sequence": 10,
      "revision": 1,
      "status": "live",
      "innings": 1,
      "runs": 52,
      "wickets": 2,
      "overs": "6.4"
    },
    "commentary": {
      "ballId": "inn1-6.4",
      "sequence": 10,
      "revision": 1,
      "innings": 1,
      "over": 6,
      "ball": 4,
      "text": "flicked through square leg for two"
    }
  }'
```

### Control Mock Provider B Steps (Optional)

```bash
# Jump to step 0..4 (step 4 simulates HTTP 503 outage)
curl -X POST "http://localhost:8082/provider/control/set-step?step=2"

# Advance one step
curl -X POST http://localhost:8082/provider/control/step
```
