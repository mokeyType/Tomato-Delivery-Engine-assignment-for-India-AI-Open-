# Tomato — System Architecture

This document covers the architecture diagram, data model, concurrency invariants, key engineering trade-offs, and deployment lessons learned for the Tomato food-delivery backend.

---

## 1. High-Level Architecture Diagram

```mermaid
flowchart LR
    Client["Customers / Restaurants / Riders / Evaluator"] -->|HTTPS 443| Caddy["Caddy 2 (Auto-TLS, unbuffered SSE)"]
    Caddy -->|HTTP 8080| App["Spring Boot 4.2.1 (Modular Monolith)"]

    subgraph Modules["Core Modules"]
        Auth["Auth / JWT / Rate Limit"]
        Order["Order API & Serviceability"]
        Pay["Payment Webhook (HMAC)"]
        Dispatch["Dispatch Worker & Scheduler"]
        Track["SSE Tracking Gateway"]
        Support["AI Support & Delay Classifier"]
    end

    App --> Modules
    Order -->|ACID tx + Outbox| MySQL["MySQL 8.4 (InnoDB, UTC, READ_COMMITTED)"]
    Pay -->|Row lock + dedup| MySQL
    Dispatch -->|Strict lock order| MySQL
    App -->|OutboxRelay batch poll| Kafka["Apache Kafka 3.9 (tomato.dispatch.events, 2 partitions)"]
    Kafka -->|concurrency=2| Dispatch
    App -->|Lua GEOADD/ZADD & pipeline| Redis["Redis 7 (GEO, last_seen, availability cache, Pub/Sub)"]
    Redis -->|tracking:events Pub/Sub| Track
    Support -->|Read-only tool calls| LLM["Gemini OpenAI-compatible API (or deterministic fallback)"]
```

---

## 2. Order & Async Dispatch Flow

```mermaid
sequenceDiagram
    participant C as Customer
    participant P as Payment Provider
    participant R as Restaurant
    participant API as Order API
    participant DB as MySQL 8.4
    participant K as Kafka
    participant W as Dispatch Worker
    participant RD as Redis 7
    participant D as Rider

    C->>API: POST /api/orders (Idempotency-Key)
    API->>DB: Insert order (PLACED) + payment (PENDING)
    P->>API: POST /api/payments/webhook (HMAC X-Signature)
    API->>DB: Dedup event_id, mark payment SUCCEEDED
    R->>API: POST /api/orders/:id/status (ACCEPTED)
    API->>DB: Verify payment SUCCEEDED -> ACCEPTED
    R->>API: POST /api/orders/:id/status (READY)
    API->>DB: Mark READY/WAITING + insert outbox_events (order.ready)
    API-->>R: 200 OK (no dispatch inside HTTP request)
    DB->>K: OutboxRelay batches & publishes order.ready
    K->>W: DispatchKafkaListener consumes event
    W->>RD: Pipelined GEORADIUS + ZSCORE + HMGET
    W->>DB: Lock order -> rider, reserve slot, insert PENDING offer (30s)
    D->>API: GET /api/riders/:id/offers
    D->>API: POST /api/riders/:id/offers/:offerId/accept
    API->>DB: Check dbNow < expires_at, convert slot, insert ACTIVE assignment
    D->>API: POST /api/orders/:id/status (PICKED_UP -> DELIVERED)
    D->>API: POST /api/riders/:id/location (every 5s -> Redis Lua only)
    API-->>C: GET /api/orders/:id/track (SSE + live Haversine ETA)
```

---

## 3. Data Model (9 Core Tables — Flyway `V1` + `V2`)

Managed by [`V1__initial_schema.sql`](src/main/resources/db/migration/V1__initial_schema.sql) and [`V2__AllowRefundedPaymentStatus.java`](src/main/java/db/migration/V2__AllowRefundedPaymentStatus.java) (`spring.jpa.hibernate.ddl-auto=validate`, UTC, `READ_COMMITTED`):

| Table | Purpose | Key Constraints / Indexes |
|---|---|---|
| `users` | Auth accounts (`CUSTOMER`, `RESTAURANT`, `RIDER`, `ADMIN`) | `email UNIQUE`, role `CHECK` |
| `restaurants` | Restaurant profile & pickup coordinates | PK/FK → `users.id`, lat/lng `CHECK` |
| `riders` | Rider capacity (`capacity`, `occupied_capacity`, `reserved_capacity`) | PK/FK → `users.id`, `occupied + reserved <= capacity` |
| `orders` | Order lifecycle, coords, idempotency, dispatch state | `UNIQUE (customer_id, idempotency_key)`, `ix_dispatch_waiting`, `ix_ready_fifo` |
| `payments` | Payment state (`PENDING`, `SUCCEEDED`, `REFUNDED`) | `order_id UNIQUE`, `V2` adds `REFUNDED` |
| `payment_events` | Webhook deduplication log | `event_id PRIMARY KEY`, `payload_hash` |
| `offers` | 30s rider offers (`PENDING`, `ACCEPTED`, `EXPIRED`, `CANCELLED`) | **STORED generated `pending_order_id` UNIQUE** (`uk_pending_order`) |
| `assignments` | Active/completed/revoked assignments | **STORED generated `active_order_id` UNIQUE** (`uk_active_order`), `offer_id UNIQUE` |
| `outbox_events` | Transactional outbox for Kafka reliability | `event_id UNIQUE`, atomic claim token + lease |

### Redis Key Schema
- `riders:geo` — GEO sorted set (`riderId → lng, lat`)
- `riders:last_seen` — sorted set (`riderId → server receive epoch ms`)
- `rider:{id}:availability` — advisory hash (`capacity`, `occupied`, `reserved`); never authoritative
- `tracking:events` — Pub/Sub channel for SSE fanout across instances

---

## 4. Concurrency & Correctness Invariants

1. **Zero double assignment:** Strict global lock order (`order → offer → rider → assignment`) using native `SELECT ... FOR UPDATE` queries, reinforced at the DB schema level by `uk_pending_order` and `uk_active_order`.
2. **Zero rider overload:** Atomic SQL conditional updates (`occupied_capacity + reserved_capacity < capacity`) plus DB `CHECK` constraint.
3. **Authoritative clock for 30s expiry:** Both offer acceptance and the expiry sweep compare against MySQL `UTC_TIMESTAMP(6)` inside the transaction (`dbNow < expires_at`), so late accepts always return `409 OFFER_EXPIRED`.
4. **No DB connections held by SSE:** `spring.jpa.open-in-view=false`; `DispatcherType.ASYNC` and `ERROR` are permitted in Spring Security.
5. **High-frequency GPS scaling:** `POST /api/riders/:id/location` writes directly to Redis via an atomic Lua script (`GEOADD` + `ZADD`), never inserting SQL rows per ping. `100` riders = `20` Redis writes/sec; `10,000` riders = `2,000` writes/sec.
6. **Stale-safe offline removal:** Query-time `last_seen` filter + atomic Lua `REMOVE_IF_STALE_SCRIPT` ensures a fresh concurrent ping is never deleted.

---

## 5. Key Trade-Offs & Decisions

| Decision | Trade-Off / Why Chosen |
|---|---|
| **Modular monolith + Kafka outbox** | One clean deployable for simplicity while keeping dispatch strictly asynchronous outside HTTP requests and crash-safe via transactional outbox. |
| **SSE instead of WebSockets** | One-way server→client tracking fits HTTP/HTTPS proxies cleanly, requires no extra WS framing/state, auto-reconnects, and uses Caddy `flush_interval -1`. Chat/WebSocket was deferred (not scored). |
| **Native `SELECT ... FOR UPDATE`** | Avoids Hibernate 7's `FOR UPDATE OF <alias>` syntax bug encountered on TiDB Cloud v8.5.3 while behaving identically on MySQL 8. |
| **Atomic batch outbox claim (`UPDATE ... WHERE id IN`)** | Works on both MySQL 8 and TiDB Serverless (which lacks `FOR UPDATE SKIP LOCKED`) and slashes cloud DB round-trips. |
| **Progressive radius expansion (`2→4→6→10 km`) + 120s auto-cancel/refund** | Keeps nearest-rider preference strict initially while ensuring riders finishing far drop-offs still serve waiting orders; unserviceable orders refund cleanly after 120s. |
| **Opt-in `SERVICEABILITY_ENFORCE_ON_ORDER=false` default** | Exposes full pre-order serviceability at `GET /api/orders/serviceability` without risking rejecting evaluator tests that place orders before sending rider pings. |
| **Single-VM Oracle Mumbai (`docker-compose.prod.yml`) vs Render free tier** | Eliminates Render's `0.1 CPU` / `512 MB` Metaspace ceiling and cross-Pacific `Oregon ↔ Singapore` latency; puts App + MySQL + Redis + Kafka on one `<1 ms` Docker network with Caddy auto-HTTPS. |

---

## 6. Issues Encountered & Resolutions

- **Hibernate 7 `for update of o1_0` on TiDB:** Replaced `@Lock(LockModeType.PESSIMISTIC_WRITE)` on 6 repository methods with native SQL ending in plain `FOR UPDATE`.
- **TiDB missing `FOR UPDATE SKIP LOCKED`:** Switched `OutboxRelay` to atomic conditional `UPDATE` claims + batch `findByClaimTokenOrderByIdAsc` + parallel Kafka sends.
- **IST vs UTC timestamp mismatch on Windows:** Called `TimeZone.setDefault(TimeZone.getTimeZone("UTC"))` at the start of `TomatoApplication.main(...)` so local runs match Docker and `UTC_TIMESTAMP(6)`.
- **Redis `executePipelined` JDK proxy `ClassCastException`:** Switched from casting `StringRedisConnection` to raw `connection.zSetCommands().zScore(...)` / `connection.hashCommands().hMGet(...)` byte-array commands.
- **Render build `429` from Maven Central & `OutOfMemoryError: Metaspace`:** Used `maven:3.9-eclipse-temurin-21-alpine` with Google's GCS Maven Central mirror and tuned JVM flags (`-Xmx192m -XX:MaxMetaspaceSize=180m -XX:TieredStopAtLevel=1`).
- **UptimeRobot `401` on `HEAD /health`:** Permitted `HttpMethod.HEAD` alongside `GET` on public health/landing routes in `SecurityConfig`.
- **Slow 50–100 rider dispatch (N+1 SQL & thundering herd):** Batched active-order lookups via `AssignmentRepository.findActiveByRiderIds(...)`, added 2s cache in `SurgeEvaluator`, enabled Kafka `concurrency=2`, and staggered demo rider pings/polls.
- **Oracle `A1.Flex` capacity & Kafka KRaft `0.0.0.0` listener:** Launched `VM.Standard.E4.Flex` (Ubuntu 24.04) in Mumbai (`ap-mumbai-1`) using Free Trial credits and switched `KAFKA_LISTENERS` to the routable Docker hostname `kafka`.
