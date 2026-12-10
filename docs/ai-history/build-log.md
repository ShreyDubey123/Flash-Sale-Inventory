# AI Build & Design Review Log

This directory captures the architectural decisions and milestone-by-milestone implementation flow used to construct the Flash-Sale Ticketing System.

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
- **Milestone 3:** All 7 Testcontainers/Toxiproxy chaos tests in `chaos-tests`, `load-test/k6/flash-sale.js`, `docs/DESIGN.md`, Mermaid diagrams, `README.md`.
