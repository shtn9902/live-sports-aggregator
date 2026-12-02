# Design Notes

This document walks through how the live match aggregator stores state, handles messy upstream feeds, and how it would evolve past a single node.

## Why PostgreSQL (and nothing else)

For this problem, the hard part isn't throughput — it's making sure duplicate webhooks, out-of-order deliveries, and concurrent updates don't leave match state broken or inconsistent with our deduplication log.

Using PostgreSQL 16 as both the store and the coordination layer keeps the local setup simple (no Kafka, Redis, or extra workers) while giving us two things we actually need:

1. **Single-transaction deduplication + state updates.** A push delivery records its `delivery_id` and updates the match snapshot/commentary in the same `pgx.Tx`. Either both commit or neither does.
2. **Atomic tuple comparisons.** Postgres supports `(EXCLUDED.sequence, EXCLUDED.revision) > (provider_snapshots.sequence, provider_snapshots.revision)` directly inside `ON CONFLICT ... DO UPDATE ... WHERE`. The database decides whether an incoming update wins under a row lock, so we don't need application-level mutexes or distributed locks.

## Data model

The schema (`migrations/001_init.sql`) splits canonical matches from per-provider data:

- `matches` holds canonical match IDs (`match-1001`) and a `default_status` (`scheduled`). That lets `GET /matches` and `GET /matches/{id}` return `status: "scheduled"` and `score: null` cleanly before any provider sends the first ball.
- `provider_matches` maps `(provider, provider_match_id)` to `match_id`, keeping external IDs (`a-match-1001`, `b-match-1001`) out of the client API.
- `processed_deliveries` is keyed by `(provider, delivery_id)` for push idempotency.
- `provider_snapshots` is keyed by `(provider, match_id)` and stores only the latest accepted snapshot. `overs` is kept as raw `TEXT` — cricket overs like `"1.6"` or `"0.5"` can carry provider-specific quirks, so we never parse or validate it.
- `provider_commentary` is keyed by `(provider, match_id, ball_id)` with an index on `(provider, match_id, sequence ASC, ball_id ASC)`. Keeping each ball as its own row lets a delayed ball (`seq=3`) slot right in between `seq=2` and `seq=4`, and lets a later revision (`rev=2`) overwrite the text of an existing ball in place.

## Concurrency & race conditions

Webhook requests can arrive concurrently on separate HTTP goroutines. Rather than serializing writes in Go memory (which breaks the moment you run two aggregator replicas), we let Postgres row locks serialize conflicting writes.

If `sequence=4` and `sequence=3` arrive at the same time on two different requests, both run `INSERT ... ON CONFLICT DO UPDATE ... WHERE (EXCLUDED.sequence, EXCLUDED.revision) > (...)`. Whichever reaches the row first commits `(4, 1)`; the second request wakes up, re-evaluates the `WHERE` clause against `(4, 1)`, sees `3 > 4` is false, and becomes a no-op.

On the polling side, Provider B's poller runs in a single sequential loop (`PollOnce` per tick), so two poll cycles don't overlap and race each other.

## Idempotency: push vs. poll

Push and poll feeds behave differently, so they handle idempotency differently:

- **Push (Provider A):** Every webhook carries a `deliveryId`. Inside the transaction, we first resolve `providerMatchId` (returning `404` if unknown so garbage doesn't fill `processed_deliveries`), then run `INSERT INTO processed_deliveries ... ON CONFLICT DO NOTHING`. If `RowsAffected() == 0`, we commit and return `200 OK` immediately without touching snapshots or commentary.
- **Poll (Provider B):** Polling endpoints don't have delivery IDs; consecutive polls routinely return the exact same score and commentary list. Instead of tracking poll IDs, idempotency falls out of the `WHERE` guards: equal `(sequence, revision)` on snapshots and `EXCLUDED.revision > provider_commentary.revision` on commentary evaluate to false, leaving stored rows untouched with zero duplicate commentary entries.

Provider B's `asOf` timestamp is saved as metadata only. Ordering always uses `(sequence, revision)`, so a stale snapshot `(9, 1)` with a newer `asOf` timestamp still loses to `(11, 1)`.

## Push vs. poll semantics & error handling

For `POST /webhooks/provider-a`:
- Bad JSON, missing fields, or an invalid status enum returns `400 Bad Request`.
- An unmapped `providerMatchId` returns `404 Not Found`.
- A database failure returns `500 Internal Server Error` so Provider A knows to retry.
- `200 OK` is sent **only after** `tx.Commit` succeeds.

For Provider B polling:
- `PollOnce` fetches both `/score` and `/commentary` and validates them in memory before opening a DB transaction.
- If either request times out, returns `503 Service Unavailable` (or any non-`200`), or returns invalid JSON, the poller logs the error and exits the cycle without touching the database. The last good score and commentary stay queryable.

## Provider precedence & sequence isolation

Provider A's sequence numbers and Provider B's sequence numbers are completely independent — `sequence=4` from Provider A cannot be compared against `sequence=999` from Provider B.

Because `provider_snapshots` and `provider_commentary` both include `provider` in their primary key, both feeds ingest into their own isolated rows. Client read endpoints filter strictly on `provider = PRIMARY_PROVIDER` (defaulting to `provider-a`). Even if Provider B has `sequence=999`, it never overwrites Provider A's view, and switching `PRIMARY_PROVIDER=provider-b` fails over cleanly without re-ingesting anything.

## Failure recovery

- **Crash before DB commit:** The Postgres transaction rolls back automatically. Nothing is written to `processed_deliveries` or the match tables, so Provider A's retry succeeds cleanly.
- **Crash after DB commit, before sending HTTP 200:** Provider A retries with the same `deliveryId`, hits `processed_deliveries`, and gets `200 OK` without double-applying the event.
- **Container/process restart:** State lives in Postgres (`pgdata` volume). On startup, `AUTO_MIGRATE=true` runs the idempotent schema/seed SQL and the server picks up where it left off.
- **DB outage:** `/health` returns `503`, webhooks return `500` (triggering retries), and polling cycles fail without corrupting stored state.

## Caching

There is no in-memory or Redis cache in this implementation. Locally, Postgres handles indexed single-row lookups (`(provider, match_id)`) in well under a millisecond, and skipping a cache eliminates stale-read edge cases and invalidation plumbing.

At higher traffic, a read-through cache (Redis or CDN edge caching) keyed by `(primary_provider, match_id)` makes sense:
- Cache `/matches/{id}/score` with a very short TTL (1–2s) or invalidate via Postgres `LISTEN/NOTIFY` whenever a snapshot tuple actually advances.
- Cache commentary pages or use cursor pagination so clients only pull deltas.

## First bottleneck & scaling up

If this grew to hundreds of concurrent live matches and heavy fan read traffic, the first bottleneck would be **single-primary Postgres contention**: thousands of `GET /score` and `GET /commentary` queries competing for CPU and connections with write transactions, alongside a single sequential Provider B polling loop falling behind as the match list grows.

To scale from here without changing the core correctness model:
1. **Separate reads from writes:** Route client `GET` traffic to Postgres read replicas behind Redis/CDN caching with request coalescing (`singleflight`) so hot matches don't stampede the DB.
2. **Paginate commentary:** Add cursor-based fetching (`?afterSequence=N`) and `ETag` / `If-None-Match` headers to `GET /matches/{id}/commentary` instead of returning the whole match history on every poll.
3. **Shard the poller:** Replace the single `PollOnce` loop with a bounded worker pool partitioned by `match_id`, adding per-match timeouts and circuit breakers for flaky upstream providers.
4. **Scale the API horizontally:** Since all deduplication and ordering invariants live in Postgres rather than in process memory, you can run multiple `aggregator` instances behind a load balancer right away.
