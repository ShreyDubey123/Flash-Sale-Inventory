# Flash-Sale Ticketing System (Java 21 + Spring Boot 3.5)

> **Redis decides who gets a fast attempt. PostgreSQL decides who actually owns the ticket.**

Reference implementation of a high-concurrency flash-sale ticketing system designed to sell **10,000 tickets in ~3 seconds** under 50,000–1,000,000 concurrent users with **zero overselling** and **no database-wide row locking on every request**.

## Prerequisites
- **JDK 21**
- **Docker** (with Docker Compose v2)
- *(Optional for load testing)* **k6**

## Modules
- [`common`](common): Shared models, event records, UUIDv7 `Ids`, epoch-aware `RedisKeys`, `LuaScripts` (`SCRIPT LOAD` + `EVALSHA`), Lua scripts (`reserve.lua`, `release.lua`, `abandon.lua`, `invariant.lua`), and Flyway migrations (`V1..V4`).
- [`ticket-api`](ticket-api): Stateless reservation API (port `8080`, Java 21 virtual threads, `NamedParameterJdbcTemplate`, Caffeine 1 s `EpochCache`, `RateLimiter`, `SoldOutFlag`, `InventoryRebuilder`, `RedisFailoverDetector`).
- [`sale-worker`](sale-worker): Background worker (port `8081`) hosting `OutboxRelay`, `PaymentInitiator`, `MockPaymentGateway`, `PaymentCallbackController`, `ExpirySweeper`, `ReconciliationJob`, and `NotificationConsumer`.
- [`chaos-tests`](chaos-tests): Testcontainers + Toxiproxy integration and chaos test suite (`./mvnw verify`).
- [`load-test`](load-test/k6/flash-sale.js): k6 spike load test targeting 50,000 virtual users over 3 seconds.

---

## 5-Minute Quick Start

### 1. Start infrastructure
```bash
docker compose up -d
```
This starts PostgreSQL 16 (`5432`), Redis 7 with AOF `everysec` (`6379`), Apache Kafka KRaft (`9092`), and Toxiproxy (`8474`).

### 2. Run unit & chaos verification
```bash
./mvnw verify
```
*(Run `./mvnw test` for fast unit tests without Docker.)*

### 3. Start `ticket-api` and `sale-worker`
In terminal 1 (`ticket-api` runs Flyway migrations on startup):
```bash
./mvnw -pl ticket-api spring-boot:run
```
In terminal 2:
```bash
./mvnw -pl sale-worker spring-boot:run
```

### 4. Create a 10,000-ticket sale
```bash
curl -s -X POST http://localhost:8080/admin/sales \
  -H "Content-Type: application/json" \
  -d '{"name":"Stadium Tour 2026","totalTickets":10000,"holdSeconds":300}'
```

### 5. Reserve a ticket & check order status
```bash
curl -i -X POST http://localhost:8080/api/sales/1/reservations \
  -H "X-User-Id: 42"
```

### 6. Run the k6 load test
```bash
k6 run -e BASE_URL=http://localhost:8080 -e SALE_ID=1 load-test/k6/flash-sale.js
```

### 7. Inspect stats & reconciliation invariants
```bash
curl -s http://localhost:8080/admin/sales/1/stats
curl -s http://localhost:8080/admin/sales/1/invariants
```

---

## Proof Points

| Claim | Evidence |
|---|---|
| **Zero overselling** (10k tickets, 50k users) | [load-test/summary.json](load-test/summary.json) — `9,085` `PAID` + `915` `available` = `10,000`, **0 oversold** |
| **Failure & chaos recovery** (8/8 pass) | [docs/ai-history/chaos-test-results.log](docs/ai-history/chaos-test-results.log) — concurrency, Redis failover, Toxiproxy ambiguous commit, expiry race, fencing, duplicate/late callbacks |
| **Architecture & trade-offs** | [docs/DESIGN.md](docs/DESIGN.md) — 18 sections + measured results + failure table |
| **Visual architecture** | [docs/diagrams/](docs/diagrams) — 4 Mermaid sources + exported PNGs |
| **AI build & debugging log** | [docs/ai-history/build-log.md](docs/ai-history/build-log.md) |

---

## Documentation
- Architecture & failure analysis: [docs/DESIGN.md](docs/DESIGN.md)
- Diagrams: [docs/diagrams/](docs/diagrams)
- AI design & build log: [docs/ai-history/build-log.md](docs/ai-history/build-log.md)
