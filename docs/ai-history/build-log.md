# AI Build & Design Review Log

This directory captures the architectural decisions, milestone-by-milestone implementation, and real bugs caught and fixed during chaos and load testing of the Flash-Sale Ticketing System.

## Design Review & Frozen Architecture Decisions
1. **Thesis:** Redis decides who gets a fast attempt; PostgreSQL decides who actually owns the ticket.
2. **Persistence choice:** `NamedParameterJdbcTemplate` with explicit SQL (no JPA) to eliminate dirty-checking surprises and support Postgres partial unique indexes, `pg_advisory_xact_lock_shared`, `FOR UPDATE SKIP LOCKED`, and `UPDATE ... RETURNING`.
3. **Global ticket PK collision prevention:** Ticket IDs formatted as `S{saleId}-T{00001..}` so multiple sales coexist in the `tickets` table.
4. **Epoch source of truth:** `sales.epoch` in PostgreSQL cached for 1 s per pod with Caffeine (never read from Redis, preventing split-brain/rollback after failover).
5. **Ambiguous commit settlement:** No extra `confirming_orders` table; UUIDv7 `orderId` embedded timestamp in Redis `holds` lets `GET /api/orders/{orderId}` return `200 CONFIRMING` inside the 10 s grace window and lets `ReconciliationJob` (Invariant 2) reclaim leaked holds afterward.
6. **Phantom ticket guard:** `reserve.lua` checks `HEXISTS holds` before claiming a popped ticket; on DB `uq_active_ticket` violation, `ReservationService` invokes `abandon.lua` (dropping the conflicting claim without returning an owned ticket to `available`) and triggers immediate reconciliation.

## Build Milestones Completed
- **Milestone 1:** Multi-module Maven parent + wrapper (`common`, `ticket-api`, `sale-worker`, `chaos-tests`), `docker-compose.yml`, Flyway `V1..V4`, Lua scripts (`reserve.lua`, `release.lua`, `abandon.lua`, `invariant.lua`), admin sale creation, end-to-end reservation flow, `ReservationOutcomeClassifierTest`, `RedisKeysTest`, `IdsTest`.
- **Milestone 2:** `OutboxRelay`, `PaymentInitiator`, `MockPaymentGateway`, `PaymentStateMachine`, `PaymentCallbackController`, `ExpirySweeper`, `InventoryRebuilder`, `RedisFailoverDetector`, `ReconciliationJob`, `NotificationConsumer`, `PaymentStateMachineTest`.
- **Milestone 3:** All 7 Testcontainers/Toxiproxy chaos tests (`8/8` test methods) in `chaos-tests`, `load-test/k6/flash-sale.js`, `docs/DESIGN.md`, Mermaid `.mmd` + `.png` diagrams, `README.md`.

## Debugging & Verification Log (Bugs Caught During Testing)

### 1. Chaos Testing: `AmbiguousCommitTest` Grace Window Race
- **Symptom:** `GET /api/orders/{orderId}` inside `uncommittedAmbiguousHoldIsHeldDuringGraceWindowThenReleasedByReconciler` intermittently returned `404` instead of `200 {status: "CONFIRMING"}` under Testcontainers CPU load.
- **Triage & Rejection of Wrong Fix:** An initial debugging suggestion proposed relaxing the test assertion to accept `404`. That was rejected because spec §6 explicitly requires `200 {status: "CONFIRMING"}` while the UUIDv7 timestamp is within the grace window.
- **Root Cause & Fix:** `AbstractChaosTest` configured `flashsale.grace-window-seconds=2`, which was shorter than JVM/Docker GC jitter between `Ids.newOrderId()` and the HTTP poll. Raised test `grace-window-seconds` to `5` and post-grace sleep to `5100` ms. All `8/8` chaos tests subsequently passed ([chaos-test-results.log](chaos-test-results.log)).

### 2. Build Hygiene: Surefire + Failsafe Double Execution in `chaos-tests/pom.xml`
- **Problem:** `maven-surefire-plugin` had `<skipTests>false</skipTests>` while `maven-failsafe-plugin` also matched `**/*Test.java`, causing `./mvnw verify` to run chaos tests twice.
- **Fix:** Restored `<skipTests>true</skipTests>` on Surefire in `chaos-tests/pom.xml` so `./mvnw test` runs fast unit tests (`11/11`) and `./mvnw verify` runs `chaos-tests` once via Failsafe.

### 3. Diagram Export: Mermaid Syntax Issue in `failover-rebuild.mmd`
- **Problem:** Rendering `docs/diagrams/*.mmd` to PNG failed on `failover-rebuild.mmd` (HTTP 400) due to an unquoted `;` inside a `sequenceDiagram` `Note over` statement.
- **Fix:** Replaced `;` with `,` and exported all 4 `.png` diagrams cleanly.

### 4. Load Testing: `userId` Modulo Collision in `load-test/k6/flash-sale.js`
- **Problem:** `((__VU - 1) * 100000 + __ITER) % 50000 + 1` had `100000 % 50000 == 0`, causing every VU to reuse the same small set of user IDs.
- **Fix:** Switched to `exec.scenario.iterationInTest % TOTAL_USERS + 1` via `k6/execution` so all `50,000` iterations represent distinct users.

### 5. Load Testing: HikariCP Pool Warmup & Redis Timeout Under 50k Burst
- **Problem:** Under sudden concurrent load, cold `minimum-idle: 10` connection creation + `connection-timeout: 3000` ms + `spring.data.redis.timeout: 1500ms` caused transient `500`/`503` failures on a single-node 3.7 GiB VM.
- **Fix:** Pre-warmed HikariCP (`minimum-idle: 50`, matching `maximum-pool-size: 50`), raised `connection-timeout` to `10000` ms, and raised Redis command timeout to `5000` ms in `ticket-api/src/main/resources/application.yml`.
- **Result:** `50,000 / 50,000` valid checks (`100.00%`), `0` `500`/`503`/`202` errors, `9,085` `PAID` + `915` `available` = `10,000`, `0` oversold ([summary.json](../../load-test/summary.json)).
