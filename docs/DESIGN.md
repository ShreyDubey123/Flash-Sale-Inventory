> **Redis decides who gets a fast attempt. PostgreSQL decides who actually owns the ticket.**

---

## 1. Thesis

**Redis decides who gets a fast attempt. PostgreSQL decides who actually owns the ticket.**

In a flash sale selling 10,000 tickets to 50,000–1,000,000 concurrent users within ~3 seconds, the database cannot absorb every incoming request, nor can Redis alone guarantee zero overselling across crashes or failovers. By placing an atomic Redis Lua gate in front of PostgreSQL partial unique indexes and an append-only `orders` ledger, 98%+ of losing traffic is rejected in sub-millisecond memory operations while PostgreSQL remains the strictly serialized source of truth for ownership.

---

## 2. Problem and Requirements

- **Inventory:** 10,000 concert tickets per sale (`S{saleId}-T{00001..}`).
- **Demand:** 50,000–1,000,000 concurrent users attempting to reserve within ~3 seconds (~16k–330k+ peak RPS at the edge).
- **Hard correctness guarantees:**
  - **Zero overselling:** Active + `PAID` orders must never exceed 10,000, even across Redis crashes, network partitions, stale expiry sweepers, or duplicate/late payment webhooks.
  - **One active ticket per user per sale, one active order per ticket.**
  - **No database-wide locking on every request** (no `SELECT ... FOR UPDATE` on a shared counter row).
- **Explicit trade-off preference:** Fail-closed availability during brief Redis rebuilds (`503 PAUSED`) rather than risking double-allocation.

---

## 3. Capacity Estimates

- **Edge / Gate traffic:** 50,000–1,000,000 requests over ~3 seconds.
  - Per-user rate limiter (`rl:{userId}`), local pod `SoldOutFlag` (500 ms TTL), and CDN/WAF absorb repeat/post-sold-out floods.
  - Redis `reserve.lua` executes in O(1) (`SPOP` + `HGET`/`HSET`), comfortably handling >100k ops/s on a single Redis 7 shard.
- **Database traffic:** Only requests that pass `reserve.lua` (at most 10,000 winners + rare retries) ever reach PostgreSQL.
  - 10,000 winning `INSERT INTO orders` + `INSERT INTO outbox` transactions over 3 seconds ≈ **3,333 TPS**.
  - Because each reservation takes `pg_advisory_xact_lock_shared(:saleId)` (which allows concurrent reservations to run in parallel!) and inserts a distinct `(ticket_id, user_id)` row without contending on a shared counter row, a modest **HikariCP pool of 50 connections per `ticket-api` pod** (`postgres:16` `max_connections=300`) handles the burst cleanly.

---

## 4. Architecture Diagram

See [architecture.mmd](diagrams/architecture.mmd):

```mermaid
flowchart TD
    U[Users 50k-1M] --> CDN["CDN / WAF (Bot Filter, Per-IP Limit, Cached SOLD-OUT)"]
    CDN --> LB[Load Balancer]
    LB --> API["ticket-api (Stateless Spring Boot 3.5, Java 21 Virtual Threads)"]

    API -->|"a) Rate limit (rl:{userId}) & b) Local soldOut flag (500ms TTL)"| R["Redis 7 (AOF everysec, Epoch-namespaced keys)"]
    API -->|"c) reserve.lua (EVALSHA)"| R
    API -->|"d) Ownership txn (advisory lock + orders + outbox)"| PG["PostgreSQL 16 (Source of Truth)"]

    PG -->|"OutboxRelay (100ms, SKIP LOCKED)"| K["Apache Kafka (KRaft)"]
    K -->|TicketReserved| PI[PaymentInitiator]
    PI -->|idempotencyKey = orderId| PGW[MockPaymentGateway]
    PGW -->|"POST /api/payments/callback"| W_CB[PaymentCallbackController]
    W_CB -->|"CAS + payment_events dedupe"| PG
    K -->|"OrderPaid / OrderExpired / RefundRequested"| NC[NotificationConsumer]

    SW["sale-worker"] -->|"ExpirySweeper (1s, SKIP LOCKED)"| PG
    SW -->|"Fenced release.lua"| R
    SW -->|"ReconciliationJob (5s, Invariants 1 & 2)"| R
    SW -->|"ReconciliationJob"| PG
```

---

## 5. Data Model

Migrations live in `common/src/main/resources/db/migration/V1..V4` (executed exclusively by `ticket-api` via Flyway). Persistence uses `NamedParameterJdbcTemplate` with explicit SQL (no JPA).

- **`sales` (`V1`):** `id BIGINT PK`, `name`, `status ('DRAFT','OPEN','PAUSED','CLOSED')`, `epoch INT`, `hold_seconds INT`.
- **`tickets` (`V1`):** `ticket_id VARCHAR(32) PK` (`S{saleId}-T{00001..}`), `sale_id BIGINT FK`. Including `saleId` in the PK prevents collisions across sales.
- **`orders` (`V2`):** `id UUID PK` (app-generated **UUIDv7** serving as both fencing token and creation timestamp), `sale_id`, `ticket_id`, `user_id`, `epoch`, `status`, `expires_at`.
  - **Partial unique indexes (the final oversell guard):**
    - `uq_active_ticket ON orders(ticket_id) WHERE status IN ('RESERVED','PAYMENT_PENDING','PAID')`
    - `uq_active_user ON orders(sale_id, user_id) WHERE status IN ('RESERVED','PAYMENT_PENDING','PAID')`
  - **Append-only history:** Expired or failed orders stay `EXPIRED`/`FAILED` forever; a subsequent purchase attempt inserts a brand-new row with a new UUIDv7 `orderId`. This preserves complete auditability and ensures old fencing tokens can never collide with new owners.
- **`outbox` (`V3`):** `id BIGSERIAL PK`, `aggregate_id UUID`, `event_type`, `payload JSONB`, `published_at`. Partial index on `WHERE published_at IS NULL`.
- **`payment_events` (`V4`):** `provider_event_id TEXT PK` deduplicates duplicate payment gateway callbacks atomically via `INSERT ... ON CONFLICT DO NOTHING`.

---

## 6. Redis Model

All sale keys share the `{sale:id}` hash tag so Redis Cluster keeps them in the same hash slot, and are namespaced by epoch `e`:

| Key | Type | Purpose |
|---|---|---|
| `sale:{sale:id}:epoch` | String | Informational epoch pointer (not the source of truth) |
| `sale:{sale:id}:e{e}:available` | `SET` | Ticket IDs currently free to claim |
| `sale:{sale:id}:e{e}:holds` | `HASH` | `ticketId -> orderId` (in-flight or paid) |
| `sale:{sale:id}:e{e}:buyers` | `HASH` | `userId -> orderId` (prevents duplicate attempts in Redis) |
| `rl:{userId}` | String | Per-user rate-limit counter |

- **Why `SET` instead of `LIST`?** `SET` supports O(1) `SPOP` for random ticket pop, O(1) `SADD` for idempotent fenced release, and O(1) `SISMEMBER` inside `invariant.lua` without duplicate entries ever entering `available`.
- **Lua scripts (`SCRIPT LOAD` + `EVALSHA` with `NOSCRIPT` auto-reload):**
  - `reserve.lua`: Checks `HEXISTS buyers userId`, `SPOP available`, and verifies `HEXISTS holds ticketId == 0` (phantom guard—if a ticket is already held, drops it and pops the next one) before setting `buyers` and `holds`.
  - `release.lua`: Fenced by `orderId` (`HGET holds ticketId == orderId` before `HDEL` + `SADD`, and `HGET buyers userId == orderId` before `HDEL`).
  - `abandon.lua`: Fenced drop of `holds`/`buyers` **without** `SADD` back to `available` (used when `uq_active_ticket` proves someone else already owns the ticket).
  - `invariant.lua`: Atomically computes `{SCARD(available), HLEN(holds), overlapCount}`.

---

## 7. Request Flow

See [request-flow.mmd](diagrams/request-flow.mmd):

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant API as ticket-api
    participant RL as Redis (RateLimit & Gate)
    participant PG as PostgreSQL

    User->>API: POST /api/sales/{saleId}/reservations (X-User-Id)
    API->>RL: INCR rl:{userId}
    API->>API: Check local soldOut flag (500 ms TTL)
    API->>API: orderId = UUIDv7, epoch = EpochCache(saleId)
    API->>RL: EVALSHA reserve.lua (available, buyers, holds)
    API->>PG: BEGIN + pg_advisory_xact_lock_shared(saleId)
    API->>PG: SELECT status, epoch + INSERT orders + INSERT outbox
    PG-->>API: COMMIT / Rollback / Ambiguous reset
```

### Outcome Mapping

| DB Outcome | Action | HTTP |
|---|---|---|
| Commit OK | Reply after commit | `200 {orderId, ticketId, expiresAt}` |
| `uq_active_ticket` violation (phantom ticket) | Fenced `abandon.lua` (NOT `release.lua`), trigger immediate reconciliation, retry with new `orderId` (max 3) | — |
| `uq_active_user` violation | Fenced `release.lua` | `409 DUPLICATE` |
| Epoch mismatch | Fenced `release.lua` on old epoch, invalidate `EpochCache`, retry once with fresh epoch | — |
| Sale not `OPEN` (`PAUSED`) | Fenced `release.lua` | `503 PAUSED` (`Retry-After: 1`) |
| Definite rollback (before commit) | Fenced `release.lua` | `500` |
| **Ambiguous commit** (timeout/reset during `COMMIT`) | **Never release in request path.** Try `SELECT 1 FROM orders WHERE id=:orderId`: found → `200`; missing/lookup fails → `202` | `202 {orderId, ticketId, expiresAt, status:"CONFIRMING"}` |

**Epoch source of truth:** PostgreSQL `sales.epoch`, cached per pod via Caffeine for 1 second. Redis is never used as the source of truth for epoch because a failover can lose or roll back Redis keys.

---

## 8. Payment State Machine

See [payment-state-machine.mmd](diagrams/payment-state-machine.mmd).

- `PaymentInitiator` consumes `TicketReserved` from Kafka, calls `MockPaymentGateway` with `idempotencyKey = orderId`, and performs CAS `RESERVED -> PAYMENT_PENDING`.
- `POST /api/payments/callback` deduplicates via `INSERT INTO payment_events ... ON CONFLICT DO NOTHING`.
- `SUCCESS` runs CAS `PAYMENT_PENDING|RESERVED -> PAID` + outbox `OrderPaid`. If CAS matches 0 rows and the order is `EXPIRED`, it runs CAS `EXPIRED -> REFUND_PENDING` + outbox `RefundRequested`.
- `FAILURE` runs CAS `PAYMENT_PENDING|RESERVED -> FAILED` followed by fenced Redis `release.lua` after commit.

---

## 9. Expiry and Fenced Release

- `ExpirySweeper` runs every 1 second per sale under `pg_advisory_xact_lock_shared(:saleId)`.
- Selects up to 500 expired `RESERVED`/`PAYMENT_PENDING` orders with `FOR UPDATE SKIP LOCKED`, updates them to `EXPIRED` with `RETURNING`, and writes `OrderExpired` to `outbox` in the same transaction.
- **Strictly after commit**, calls `release.lua` on each row's recorded `epoch`.
- If a delayed sweeper executes `release.lua` after the ticket has already been re-sold under a newer `orderId`, `HGET holds ticketId == oldOrderId` evaluates to false and the release is a safe no-op.

---

## 10. Outbox and Kafka Delivery Semantics

- `ticket-api` and `sale-worker` never publish to Kafka inline in request or payment/expiry transactions; they insert into `outbox` atomically with the state change.
- `OutboxRelay` polls every 100 ms (`SELECT ... WHERE published_at IS NULL ORDER BY id LIMIT 200 FOR UPDATE SKIP LOCKED`), publishes with an idempotent producer (`acks=all`, `enable.idempotence=true`, partition key = `aggregate_id`), and sets `published_at = now()`.
- Delivery is **at-least-once**, and all consumers (`PaymentInitiator`, `NotificationConsumer`) and state transitions are idempotent.

---

## 11. Redis Failover: Fail-Closed, Advisory Locks, Epoch Rebuild

See [failover-rebuild.mmd](diagrams/failover-rebuild.mmd).

1. `RedisFailoverDetector` monitors Lettuce connection events (`DisconnectedEvent`, `ConnectionActivatedEvent`) and polls Redis `INFO server` `run_id` / epoch key existence.
2. `InventoryRebuilder` acquires `pg_advisory_xact_lock(:saleId)` (exclusive), which waits for all in-flight shared reservation/expiry transactions to finish and blocks new ones.
3. Sets `sales.status = 'PAUSED'`, increments `epoch = epoch + 1`.
4. Snapshots `tickets - active orders`, writes `sale:{sale:id}:e{new}:*` and `sale:{sale:id}:epoch`, and sets `status = 'OPEN'`.
5. Old-epoch keys are orphaned and deleted asynchronously. Any pod hitting Postgres during `PAUSED` or with a stale epoch fails closed (`503 PAUSED`) or refreshes its 1 s `EpochCache` and retries once.

---

## 12. Reconciliation Invariants

`ReconciliationJob` runs every 5 seconds (skipping `PAUSED` sales) and exposes results at `GET /admin/sales/{id}/invariants` and Micrometer gauges (`flashsale.reconcile.*`):

- **Invariant 1 (Redis-internal, exact):** `overlap == 0` AND `SCARD(available) + HLEN(holds) == COUNT(tickets)`. Violation triggers an alert and full epoch rebuild.
- **Invariant 2 (Redis ↔ DB, eventual, same epoch):**
  - Every active DB order (`RESERVED`, `PAYMENT_PENDING`, `PAID`) must match `holds[ticketId] == orderId`. Missing entry triggers an epoch rebuild.
  - Any `holds` entry with no DB row whose UUIDv7 timestamp age exceeds the **grace window (10 s)** is classified as a leak and cleaned up with fenced `release.lua` (clearing both `holds` and `buyers`). This settles every `202 CONFIRMING` response whose transaction actually rolled back on Postgres, without requiring a `confirming_orders` table.

---

## 13. Failure Scenarios Table

| Scenario | Behavior | Guarantee Preserved |
|---|---|---|
| **Redis crash / restart** | `RedisFailoverDetector` sees `run_id` change or missing epoch key; `InventoryRebuilder` pauses sale, increments epoch, rebuilds Redis from Postgres snapshot | Zero overselling; brief `503 PAUSED` |
| **DB slow / pool pressure** | HikariCP bounds DB concurrency; `reserve.lua` gate ensures only winners touch DB; timeouts during commit return `202 CONFIRMING` | No DB lock amplification; no premature release |
| **Ambiguous commit (TCP RST during `COMMIT`)** | Request checks `SELECT 1 FROM orders WHERE id=:id`; if missing/unreachable, returns `202 CONFIRMING` and **never releases**; `ReconciliationJob` settles after 10 s grace window | Committed orders are never double-sold |
| **Outbox relay down** | `outbox` rows accumulate in Postgres safely; `ExpirySweeper` still reclaims unpaid holds | No lost events; at-least-once recovery on restart |
| **Kafka down** | `OutboxRelay` leaves `published_at IS NULL` and retries next tick | Request path unaffected (Kafka not on request path) |
| **Stale expiry sweeper** | `release.lua` checks `HGET holds ticketId == orderId` | Stale release is an atomic no-op |
| **Late or duplicate payment webhook** | `payment_events` PK dedupes duplicates; CAS `EXPIRED -> REFUND_PENDING` emits `RefundRequested` | Exactly one state transition; zero double ownership |
| **Pod crash after `SPOP` before DB commit** | `holds` entry remains with UUIDv7 timestamp; after 10 s grace window `ReconciliationJob` releases leaked hold | Temporary undersell healed automatically |

---

## 14. Alternatives Rejected

- **`SELECT ... FOR UPDATE` on a shared counter row:** Serializes all 10,000+ transactions on a single row lock, collapsing throughput and causing lock-wait timeouts.
- **Optimistic version counter (`UPDATE inventory SET remaining = remaining - 1 WHERE version = ?`):** Causes massive retry storms under 50k concurrent users.
- **DB-only queue / `SKIP LOCKED` on `tickets`:** Forces all 50,000–1,000,000 requests into Postgres connections and row scans.
- **Redis-only inventory:** Cannot survive un-synced AOF loss (`appendfsync everysec`) or split-brain without overselling.

---

## 15. Trade-offs

- **Brief pause during rebuild:** Exclusive `pg_advisory_xact_lock` pauses reservations (`503 PAUSED`) for milliseconds while repopulating Redis on failover.
- **Temporary undersell of leaked holds:** An ambiguous commit that rolled back or a pod crash between `SPOP` and `COMMIT` holds a ticket out of `available` for up to 10 s (grace window) + ≤5 s (reconciler interval) before release.
- **Local `SoldOutFlag` staleness (≤500 ms):** If a ticket expires while `soldOut` is cached locally on a pod, that pod returns `409 SOLD_OUT` for at most 500 ms before re-validating `SCARD available`.

---

## 16. Test and Load Results

### Unit Tests (executed via `./mvnw test`)
- `RedisKeysTest`: Verifies `{sale:id}` hash-tag slot co-location and epoch isolation.
- `IdsTest`: Verifies UUIDv7 generation and 48-bit timestamp extraction for grace-window age checks.
- `ReservationOutcomeClassifierTest`: Verifies mapping of `uq_active_ticket`, `uq_active_user`, epoch mismatch, paused sale, pre-insert failures, and post-insert ambiguous commits.
- `PaymentStateMachineTest`: Verifies all valid and terminal CAS transitions including late payment refund transitions.

### Integration & Chaos Suite (`chaos-tests`, executed via `./mvnw verify` with Docker)
Verified in [`docs/ai-history/chaos-test-results.log`](ai-history/chaos-test-results.log) (**8/8 passed, 0 failures, 0 errors, 0 skipped**, total Maven run time `02:17 min`):

| Test | Scenario | Result | Elapsed |
|---|---|---|---|
| `AmbiguousCommitTest` (2 tests) | Toxiproxy TCP reset during `COMMIT`; uncommitted leak settlement after 5 s grace window | Passed (2/2) | 99.77 s *(includes container startup)* |
| `DuplicatePaymentCallbackTest` | 5 concurrent duplicate callbacks produce 1 transition and 1 `OrderPaid` outbox row | Passed (1/1) | 0.254 s |
| `ExpiryRaceTest` | Races `ExpirySweeper` against concurrent payment callbacks | Passed (1/1) | 3.605 s |
| `LatePaymentRefundTest` | `SUCCESS` webhook after `EXPIRED` transitions order to `REFUND_PENDING` without double-owning | Passed (1/1) | 0.217 s |
| `RedisFailoverChaosTest` | Wipes/restarts Redis mid-sale with concurrent reservations and random payments; asserts active + `PAID` ≤ 10,000 | Passed (1/1) | 5.971 s |
| `ReservationConcurrencyTest` | 10,000 tickets, 50,000 parallel users → exactly 10,000 active orders, 0 duplicate tickets/users, Redis invariants hold | Passed (1/1) | 7.427 s |
| `StaleReleaseFencingTest` | Proves stale `release.lua` call with old `orderId` is a no-op after ticket re-sale | Passed (1/1) | 0.213 s |

### Load Test (`load-test/k6/flash-sale.js`)
Executed on a single-node local environment (WSL2 Linux, 3.7 GiB RAM, `ticket-api` `-Xmx768m` + `sale-worker` `-Xmx256m` + PostgreSQL 14 + Redis + Kafka KRaft + `k6 v2.4.0` sharing the same host) against a 10,000-ticket sale (`saleId=2`, 50,000 unique users across 300 VUs, `MockPaymentGateway` enabled with 90% success rate):

| Metric | Measured Value |
|---|---|
| Total requests / concurrency | **50,000** iterations across **300 VUs** (`checks_succeeded`: **100.00%**) |
| Throughput (overall avg) | **1,128.03 req/s** (44.3 s total run; ~2,800+ req/s post-sell-out `409` rejection rate) |
| Latency (`http_req_duration`) | **min:** `3.56 ms` · **p50:** `113.94 ms` · **avg:** `260.65 ms` · **p90:** `733.86 ms` · **p95:** `1.07 s` · **p99:** `2.17 s` · **max:** `3.95 s` |
| Time to initial sell-out (10,000 tickets) | **~30 s** on single-node 3.7 GiB host *(10,092 total `200`s including re-reservations of 1,007 mock payment failures)* |
| HTTP breakdown | **`200 OK`:** `10,092` · **`409 SOLD_OUT`:** `39,908` · **`202` / `429` / `503` / `500`:** `0` |
| Oversold count & post-settlement invariants | **0 oversold** (`PAID`: `9,085`, `FAILED`: `1,007`, `available`: `915`; `9,085 + 915 = 10,000`, `distinct_tickets = 9,085`, `distinct_users = 9,085`, `invariant1Ok: true`, `invariant2Ok: true`, `healthy: true`) |

> Note: Single-node laptop measurements include PostgreSQL WAL `fsync` contention and concurrent `MockPaymentGateway` callbacks on the same 3.7 GiB VM; horizontally scaling stateless `ticket-api` pods in front of dedicated PostgreSQL/Redis nodes increases DB/API throughput proportionally. Summary JSON is stored at [`load-test/summary.json`](../load-test/summary.json).

---

## 17. Decisions Taken & Out of Scope

### Architectural Decisions
1. **Ticket IDs:** `S{saleId}-T{00001..}` generated in batch inside the admin transaction so `tickets.ticket_id` PK never collides across sales.
2. **Epoch caching:** Read from Postgres `sales.epoch`, cached 1 s per pod in Caffeine; invalidate + retry once on mismatch; `503` only when actually `PAUSED`.
3. **Ambiguous commit:** No `confirming_orders` table or outbox row; the UUIDv7 `orderId` inside Redis `holds` is the durable record settled by Invariant 2 after 10 s, and polled via `GET /api/orders/{orderId}`.
4. **Toxiproxy:** Used programmatically in `chaos-tests` via Testcontainers; included in `docker-compose.yml` for manual experiments only.
5. **`202` response body:** `{orderId, ticketId, expiresAt, status: "CONFIRMING"}`.
6. **Prerequisites:** JDK 21 + Docker only.
7. **Persistence:** `NamedParameterJdbcTemplate` with explicit SQL everywhere (no JPA).
8. **Phantom tickets:** `reserve.lua` skips tickets already in `holds`; `uq_active_ticket` violations call `abandon.lua` (never `release.lua`) and trigger reconciliation.

### Out of Scope
- Production authentication/JWT (uses simplified `X-User-Id` header).
- Real external PSP integration (uses `MockPaymentGateway`).
- Multi-region active-active replication and edge CDN/WAF deployment.

---

## 18. AI Usage

Design & implementation history is documented in [docs/ai-history/build-log.md](ai-history/build-log.md).
