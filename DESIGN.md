# Live Sports Match Data Aggregator — Design Document

## 1. Overview & Architecture

The Live Sports Match Data Aggregator consolidates live cricket score snapshots and ball-by-ball commentary from two heterogeneous upstream feeds:

- **Provider A (Push / Webhook):** Delivers discrete ball/score events via `POST /webhooks/provider-a` with at-least-once semantics, potential duplicate `deliveryId` retries, out-of-order arrival, and post-event revisions.
- **Provider B (Pull / Polling):** Exposes `GET /provider/matches/{id}/score` and `GET /provider/matches/{id}/commentary`, polled sequentially by an internal background worker.

Normalized state is persisted in PostgreSQL and exposed to downstream clients through read endpoints (`GET /matches`, `GET /matches/{id}`, `GET /matches/{id}/score`, `GET /matches/{id}/commentary`) scoped strictly to `PRIMARY_PROVIDER`.

---

## 2. Database Choice

**PostgreSQL 16** was chosen as the sole state store and coordination primitive:

- **ACID Transactions:** Push deduplication (`processed_deliveries`) and state mutations (`provider_snapshots`, `provider_commentary`) commit or roll back together in a single transaction, eliminating split-brain states between dedup logs and match state.
- **Native Row-Value Tuple Comparisons:** PostgreSQL natively supports `(EXCLUDED.sequence, EXCLUDED.revision) > (provider_snapshots.sequence, provider_snapshots.revision)` inside `ON CONFLICT ... DO UPDATE ... WHERE`, making monotonic ordering atomic at the storage engine level.
- **Crash Durability:** Committed writes survive process crashes and container restarts without requiring external brokers (Kafka, RabbitMQ) or distributed caches (Redis).

---

## 3. Data Model & Schema Rationale

The schema separates canonical match identity from provider-specific feeds:

1. **`matches`**: Canonical match catalog (`id`, `default_status`). Allows clients to query scheduled matches before any provider snapshot arrives (`status = 'scheduled'`, `score = null`).
2. **`provider_matches`**: Maps `(provider, provider_match_id) -> match_id`. Decouples external IDs (`a-match-1001`, `b-match-1001`) from internal canonical IDs (`match-1001`).
3. **`processed_deliveries`**: Keyed by `(provider, delivery_id)`. Guarantees idempotent handling of push webhook retries.
4. **`provider_snapshots`**: Keyed by `(provider, match_id)`. Stores only the latest accepted `(sequence, revision)` score snapshot per provider and match. `overs` is stored verbatim as `TEXT` (an opaque provider-supplied string) and is never parsed or recalculated.
5. **`provider_commentary`**: Keyed by `(provider, match_id, ball_id)` with a composite index `(provider, match_id, sequence ASC, ball_id ASC)`. Supports late out-of-order ball insertion and in-place revision corrections without duplicating balls.

---

## 4. Concurrency & Race Condition Prevention

Concurrent webhook deliveries or overlapping writes are serialized safely by PostgreSQL without application-level distributed locks:

- **Single-Transaction Atomicity:** Every push event executes inside one `pgx.Tx`.
- **Row-Level Conflict Locking:** `INSERT ... ON CONFLICT DO UPDATE ... WHERE ...` acquires the row lock on the target `(provider, match_id)` or `(provider, match_id, ball_id)` key inside PostgreSQL. If two goroutines race with `(sequence=4, revision=1)` and `(sequence=3, revision=1)`, whichever commits first sets the state and the `WHERE` predicate guarantees the older tuple can never overwrite the newer tuple.
- **Sequential Poller:** Provider B's poller runs in a single loop (`PollOnce` per tick), preventing overlapping HTTP poll cycles from racing against each other.

---

## 5. Idempotency

Idempotency is enforced differently for push vs. pull ingestion:

- **Push (Webhook):** `INSERT INTO processed_deliveries (provider, delivery_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`. If `RowsAffected() == 0`, the transaction commits immediately and returns `200 OK` without touching `provider_snapshots` or `provider_commentary`. Because the dedup insert and state upserts share one transaction, a crash before commit leaves neither recorded (allowing safe retry), while a crash after commit records both.
- **Pull (Polling):** Polling does not carry unique `deliveryId`s and routinely returns identical state across consecutive polls. Idempotency is achieved naturally via the monotonic `WHERE` guards: equal `(sequence, revision)` on snapshots and `EXCLUDED.revision > provider_commentary.revision` on commentary evaluate to false on repeated or stale responses, performing zero state regressions and zero duplicate commentary rows.

---

## 6. Push vs. Poll & Crash / ACK Semantics

- **Acknowledge After Commit:** `POST /webhooks/provider-a` returns `200 OK` **only after** `tx.Commit(ctx)` succeeds. If the database is unavailable or the transaction fails, the endpoint returns `500 Internal Server Error` so Provider A retries delivery.
- **Validation vs. Mapping Errors:** Malformed JSON or invalid enum values return `400 Bad Request`; unknown `providerMatchId` returns `404 Not Found` (preventing unmapped garbage from entering `processed_deliveries`).
- **Polling Resilience:** Provider B fetches both `/score` and `/commentary` and validates payloads in memory before opening a transaction. On any network error, timeout, or non-`200` status (such as `503 Service Unavailable`), the poller logs the failure and aborts the cycle without touching PostgreSQL.

---

## 7. Provider Precedence & Sequence Isolation

Providers operate on independent, non-comparable sequence spaces (`sequence=4` on Provider A cannot be compared against `sequence=999` on Provider B). Therefore:

- Both `provider_snapshots` and `provider_commentary` partition keys by `provider`.
- Client read queries (`GET /matches`, `GET /matches/{id}`, `GET /matches/{id}/score`, `GET /matches/{id}/commentary`) filter strictly on `provider = PRIMARY_PROVIDER` (default `provider-a`).
- Provider B continues ingesting in the background into its own rows, enabling instant failover by changing `PRIMARY_PROVIDER=provider-b` without cross-provider sequence corruption.

---

## 8. Failure Recovery

- **Aggregator Crash Before DB Commit:** Transaction rolls back automatically; `processed_deliveries` has no entry; Provider A retries and succeeds cleanly.
- **Aggregator Crash After DB Commit (Before HTTP 200 ACK):** Provider A retries with the same `deliveryId`; `processed_deliveries` deduplicates it and returns `200 OK` without double-applying state.
- **Aggregator Restart:** All state lives in PostgreSQL (`pgdata` volume). On startup, `AUTO_MIGRATE=true` runs idempotent DDL (`IF NOT EXISTS` / `ON CONFLICT DO NOTHING`) and resumes serving immediately.
- **Database Outage:** `/health` returns `503`, webhooks return `500` (signaling retry), and polling cycles fail safely without corrupting state.

---

## 9. Caching Strategy

- **Why Omitted Locally:** For a single-node local deployment, omitting an in-memory or Redis cache avoids stale-read bugs, cache invalidation races, and operational complexity while PostgreSQL easily handles thousands of indexed point lookups per second.
- **At Scale:** Introduce a read-through cache (Redis or CDN edge caching) keyed by `(primary_provider, match_id)`:
  - **Score Reads:** Short TTL (e.g., 1–2s) or event-driven invalidation via PostgreSQL `LISTEN/NOTIFY` / transactional outbox upon snapshot advancement.
  - **Commentary Reads:** Cache immutable completed pages or use cursor-based `after_sequence` queries so clients only fetch new/updated balls rather than full match history.

---

## 10. Bottlenecks & Scaling to Hundreds of Concurrent Matches

- **First Expected Bottleneck:** Under heavy fan read traffic and hundreds of concurrent live matches, the first bottleneck is **single-primary PostgreSQL CPU/connection contention** (heavy `GET /matches/{id}/score` and `/commentary` reads competing with write transactions, plus sequential single-goroutine Provider B polling timing out as match count grows).
- **Scaling Plan:**
  1. **Read Replicas + Caching:** Route client `GET` traffic to PostgreSQL read replicas behind a read-through Redis cache / CDN with short TTLs and request coalescing (`singleflight`).
  2. **Cursor-Based Commentary Pagination:** Add `?afterSequence=N` / `ETag` support to `GET /matches/{id}/commentary` so clients avoid re-fetching hundreds of historical balls every second.
  3. **Partitioned Polling Workers:** Replace the single sequential Provider B loop with a bounded worker pool sharded by `match_id` (consistent hashing) with per-match rate limits and circuit breakers.
  4. **Stateless Horizontal Scaling:** Because all deduplication and ordering invariants live in PostgreSQL, multiple stateless `aggregator` API instances can scale horizontally behind a load balancer immediately.
