# Live Sports Match Data Aggregator

A small Go service (1.22+, `net/http`, `pgx/v5`) backed by PostgreSQL that pulls together live cricket match state from two different upstream feeds:

- **Provider A** pushes ball/score webhooks (`POST /webhooks/provider-a`). Deliveries can show up twice, arrive out of order, or revise an earlier ball/score.
- **Provider B** is an HTTP polling API (`GET /provider/matches/{id}/score` and `/commentary`) that the aggregator checks on a timer.

Everything goes into PostgreSQL inside transactions so stale or duplicate updates can't roll back the score. Client endpoints read only from whichever provider is configured as `PRIMARY_PROVIDER`.

## Running it locally with Docker

Start Postgres, the mock Provider B server (`:8082`), and the aggregator (`:8080`):

```bash
docker compose up --build -d
```

By default, `match-1001` starts in `scheduled` state with no score yet. To push Provider A's deterministic scenario (`d1`, `d2`, duplicate `d2`, out-of-order `d4` before `d3`, commentary revision `d5`, and score revision `d6`):

```bash
docker compose run --rm provider-a
```

Or run the walkthrough script, which waits for `/health`, triggers Provider A, and prints the resulting match, score, and commentary responses:

```bash
./scripts/demo.sh
```

If you want to wipe the database and start fresh:

```bash
docker compose down -v
docker compose up --build -d
```

## Configuration

All settings come from environment variables with local defaults:

| Variable | Default | Notes |
| --- | --- | --- |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/sports_aggregator?sslmode=disable` | Postgres connection string |
| `HTTP_ADDR` | `:8080` | Listen address for the aggregator |
| `PRIMARY_PROVIDER` | `provider-a` | Which provider's data client endpoints serve (`provider-a` or `provider-b`) |
| `PROVIDER_B_URL` | `http://localhost:8082` | Base URL for the Provider B poller |
| `POLL_INTERVAL` | `2s` | How often to poll Provider B (`0` turns off background polling) |
| `AUTO_MIGRATE` | `true` | Runs `migrations/001_init.sql` on startup |

## Tests

The integration tests run against a real PostgreSQL database (each test truncates and re-seeds the tables before running).

If you have Go 1.22+ and Postgres running locally:

```bash
go test -v ./tests/...
```

If you only have Docker (make sure `postgres` is up via `docker compose up -d postgres`):

```bash
docker run --rm --network live-sports-aggregator_default \
  -v "$(pwd)":/src -w /src \
  -e 'DATABASE_URL=postgres://postgres:postgres@postgres:5432/sports_aggregator?sslmode=disable' \
  golang:1.22-alpine go test -v ./...
```

*(Note the single quotes around `DATABASE_URL` — `zsh` treats an unquoted `?` as a glob.)*

## API examples

Check service & DB health:
```bash
curl -s http://localhost:8080/health
```

List matches (`score` is `null` until the first snapshot arrives):
```bash
curl -s http://localhost:8080/matches
```

Get a single match:
```bash
curl -s http://localhost:8080/matches/match-1001
```

Get the current score (`available` is `false` before the first snapshot; once available it returns `status`, `innings`, `runs`, `wickets`, `overs`, `sequence`, and `revision`):
```bash
curl -s http://localhost:8080/matches/match-1001/score
```

Get ball-by-ball commentary ordered by `(sequence, ball_id)`:
```bash
curl -s http://localhost:8080/matches/match-1001/commentary
```

Send a manual webhook to Provider A's endpoint:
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

Mock Provider B also exposes control endpoints if you want to step through its 5 states manually (step `4` returns `503 Service Unavailable`):
```bash
curl -X POST "http://localhost:8082/provider/control/set-step?step=2"
curl -X POST http://localhost:8082/provider/control/step
```

## Repo layout

- `cmd/aggregator` — HTTP server + background poller
- `cmd/provider-a` — deterministic push scenario runner
- `cmd/provider-b` — 5-step mock HTTP server for polling
- `internal/config` — env var loading
- `internal/domain` — domain structs, validation, and error types
- `internal/store` — PostgreSQL queries and transaction logic
- `internal/ingest` — Provider B polling loop
- `internal/api` — `net/http` handlers
- `migrations/001_init.sql` — idempotent schema + `match-1001` seed rows
- `tests/integration_test.go` — end-to-end Postgres tests

See [DESIGN.md](./DESIGN.md) for the schema, concurrency, and scaling notes.
