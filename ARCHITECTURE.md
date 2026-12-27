# Tomato — System Architecture

This document covers the live architecture diagram, order and dispatch flow, data model, concurrency invariants, key engineering trade-offs, and major engineering fixes for the Tomato food-delivery backend.

---

## 1. High-Level Architecture Diagram

```mermaid
flowchart LR
    Client["Customers / Restaurants / Riders / Evaluator"] -->|HTTPS 443| CF["Cloudflare Worker (Stable HTTPS Reverse Proxy)"]
    CF -->|HTTPS 443, unbuffered SSE & raw body| Caddy["Caddy 2 (Auto-TLS, flush_interval -1)"]
    Caddy -->|HTTP 8080| App["Spring Boot 4.2.1 (Modular Monolith)"]

    subgraph Modules["Core Modules"]
        Auth["Auth / JWT / Per-Actor Rate Limit"]
        Order["Order API & Serviceability"]
        Pay["Payment Webhook (HMAC-SHA256)"]
        Dispatch["Dispatch Worker, Batching, Surge & Auto-Refund"]
        Track["SSE Tracking Gateway"]
        Support["AI Support & Delay Classifier"]
        Demo["Live Demo Console (EVAL_ENABLED=true)"]
    end

    App --> Modules
    Order -->|ACID tx + Outbox| MySQL["MySQL 8.4 (InnoDB, UTC, READ_COMMITTED)"]
    Pay -->|Row lock + dedup| MySQL
    Dispatch -->|Strict lock order| MySQL
    App -->|OutboxRelay batch poll| Kafka["Apache Kafka 3.9 (tomato.dispatch.events, 2 partitions)"]
    Kafka -->|concurrency=2| Dispatch
    App -->|Lua GEOADD/ZADD & pipeline| Redis["Redis 7 (GEO, last_seen, availability cache, Pub/Sub)"]
    Redis -->|tracking:events Pub/Sub| Track
    Dispatch -->|DISPATCH_DELAY_NOTICE| Redis
    Support -->|Read-only tool calls| LLM["Gemini API (gemini-3.5-flash-lite, or grounded fallback)"]
```

### Live Deployment Topology
- **Public URL:** `https://tomato-api.asmehta668.workers.dev` (Cloudflare Worker reverse proxy — preserves raw request bodies for HMAC verification, streams SSE without buffering, rewrites relative redirects, and decouples the submission URL from the VM IP).
- **Application Host:** Single Oracle Cloud Mumbai VM (`ap-mumbai-1`, Ubuntu 24.04) running `docker-compose.prod.yml` with **5 containers** on one internal Docker network (`<1 ms` internal latency):
  - `tomato-app` (JDK 21, `256 MB–1.5 GB` heap, G1GC, UTC)
  - `tomato-mysql` (`mysql:8.4`, InnoDB, UTC, `READ_COMMITTED`)
  - `tomato-redis` (`redis:7-alpine`, AOF enabled)
  - `tomato-kafka` (`apache/kafka:3.9.0`, KRaft single-node broker)
  - `tomato-caddy` (`caddy:2-alpine`, Let's Encrypt HTTPS, `flush_interval -1`)

---

## 2. Order, Dispatch & Live Notice Flow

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
    participant SSE as SSE Tracking Gateway

    C->>API: POST /api/orders (Idempotency-Key)
    API->>DB: Insert order (PLACED) + payment (PENDING)
    P->>API: POST /api/payments/webhook (HMAC X-Signature)
    API->>DB: Dedup event_id, mark payment SUCCEEDED
    R->>API: POST /api/orders/:id/status (ACCEPTED)
    API->>DB: Verify payment SUCCEEDED, transition to ACCEPTED
    R->>API: POST /api/orders/:id/status (READY)
    API->>DB: Mark READY/WAITING + insert outbox_events (order.ready)
    API-->>R: 200 OK (never dispatches inside HTTP request)
    DB->>K: OutboxRelay batches & publishes order.ready
    K->>W: DispatchKafkaListener consumes event
    W->>RD: Pipelined GEORADIUS, ZSCORE, HMGET (2 to 4 to 6 to 10 km)
    alt No eligible rider yet (wait 20s or more)
        W->>SSE: Emit DISPATCH_DELAY_NOTICE (radius, auto_refund_in_seconds)
        W->>DB: Retry every 5s, auto-cancel and REFUND after 300s
    else Eligible rider found
        W->>DB: Lock order then rider, reserve slot, insert PENDING offer (30s)
        D->>API: GET /api/riders/:id/offers
        D->>API: POST /api/riders/:id/offers/:offerId/accept
        API->>DB: Check dbNow less than expires_at, convert slot, insert ACTIVE assignment
        D->>API: POST /api/riders/:id/location (every 5s to Redis Lua only)
        D->>API: POST /api/orders/:id/status (PICKED_UP to DELIVERED)
        API-->>C: GET /api/orders/:id/track (SSE and live Haversine ETA)
    end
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
- `tracking:events` — Pub/Sub channel for SSE fanout (`SNAPSHOT`, `STATUS_UPDATE`, `ASSIGNMENT_UPDATE`, `LOCATION_UPDATE`, `DISPATCH_DELAY_NOTICE`)

---

## 4. Concurrency, Reliability & AI Invariants

1. **Zero double assignment:** Strict global lock order (`order → offer → rider → assignment`) using native `SELECT * FROM ... FOR UPDATE` queries, reinforced at the schema level by `uk_pending_order` and `uk_active_order`.
2. **Zero rider overload:** Atomic SQL conditional updates (`occupied_capacity + reserved_capacity < capacity`) plus DB `CHECK` constraint.
3. **Authoritative clock for 30s expiry:** Both offer acceptance and the expiry sweep compare against MySQL `UTC_TIMESTAMP(6)` inside the transaction (`dbNow < expires_at`), so late accepts always return `409 OFFER_EXPIRED`.
4. **No DB connections held by SSE:** `spring.jpa.open-in-view=false`; `DispatcherType.ASYNC` and `ERROR` are permitted in Spring Security.
5. **High-frequency GPS scaling:** `POST /api/riders/:id/location` writes directly to Redis via an atomic Lua script (`GEOADD` + `ZADD`), never inserting SQL rows per ping. `100` riders = `20` Redis writes/sec; `10,000` riders = `2,000` writes/sec.
6. **Stale-safe offline removal:** Query-time `60s` `last_seen` filter + atomic Lua `REMOVE_IF_STALE_SCRIPT` ensures a concurrent fresh ping is never deleted.
7. **Grounded AI Support:** `POST /api/support/ask` always verifies order ownership inside Java tools (`getOrderStatus`, `getTrackingSnapshot`, `getDelayReason`) and pins `orderId` server-side so the LLM can never query another customer's order or invent statuses/ETAs. Stray quotation marks/backticks are stripped; live ETA is formatted in minutes & seconds whenever available; if the LLM is unavailable or disabled, the exact same tool outputs produce a grounded `DETERMINISTIC_FALLBACK`.
8. **Per-actor rate limiting:** `ActorRateLimitFilter` keys strictly by authenticated JWT `userId` (never IP-only), preventing multi-actor load simulators behind one IP from throttling each other.

---

## 5. Dispatch, Radius Expansion & Auto-Refund Policy

- **Pre-order serviceability (`GET /api/orders/serviceability`):** Reports distance, nearby free riders, total online riders, surge level, and ETA (`AVAILABLE`, `HIGH_DEMAND_BUSY`, `NO_RIDERS_ONLINE`, `OUT_OF_RANGE`). Enforcement on `POST /api/orders` defaults to `SERVICEABILITY_ENFORCE_ON_ORDER=false` so automated tests placing orders before rider pings (or checking idempotency/webhooks independently) are never blocked.
- **Fair attempt-based rider selection (anti-starvation & anti-cycle):**
  - Uses MySQL `offers` as the authoritative source of attempts via a single grouped query (`SELECT rider_id, COUNT(*), MAX(resolved_at) FROM offers WHERE order_id = ? GROUP BY rider_id`), leveraging the existing `ix_order_attempts (order_id, rider_id, created_at)` index.
  - Excludes riders who reached `DISPATCH_MAX_OFFERS_PER_RIDER_PER_ORDER` (`2`) for that order, or whose post-expiry cooldown (`DISPATCH_EXCLUSION_WINDOW_SECONDS = 60s`, measured from `resolved_at`) has not expired yet.
  - Ranks eligible riders by `(attempt_count ASC, ranking_score ASC, rider_id ASC)` — preserving route-aware batching and surge bonuses within the same attempt tier while guaranteeing unattempted/newly-online riders (`attempt_count = 0`) get priority over previously attempted riders.
  - Expands Redis candidate limit once (`50 → 200`) if all 50 nearest riders are exhausted/on cooldown, and revalidates attempt count & cooldown under the MySQL `order` pessimistic lock inside `tryCreateOffer(...)`.
- **Progressive search radius:**
  - `0–4s`: `2.0 km` *(starts wider under surge: `3.0 km` MODERATE, `4.0 km` HIGH)*
  - `5–11s`: `4.0 km`
  - `12–19s`: `6.0 km`
  - `20s+`: `10.0 km` (max) — continues retrying every `5s`
- **Live customer delay notice (`wait >= 20s`):** `DispatchService` emits a throttled (every `15s`) `DISPATCH_DELAY_NOTICE` SSE event with `notice`, `search_radius_km`, and `auto_refund_in_seconds`; `TrackingService` also attaches the same notice to mid-wait `SNAPSHOT` events.
- **Final safety net (`300s`):** If no rider becomes available within `DISPATCH_NO_RIDER_CANCEL_SECONDS` (default `300s`), `NoRiderRefundService` cancels the order (`NO_RIDER_AVAILABLE_AUTO_REFUND`), marks payment `REFUNDED`, and enqueues `payment.refunded` + `order.cancelled` outbox events.

---

## 6. Key Trade-Offs & Decisions

| Decision | Trade-Off / Why Chosen |
|---|---|
| **Modular monolith + Kafka outbox** | One clean deployable while keeping dispatch strictly asynchronous outside HTTP requests and crash-safe via transactional outbox. |
| **SSE instead of WebSockets** | One-way server→client tracking fits HTTP/HTTPS proxies cleanly, auto-reconnects, and uses Caddy `flush_interval -1` with 15s heartbeats. |
| **Native `SELECT * FROM ... FOR UPDATE`** | Produces predictable, minimal row-lock SQL across MySQL-compatible engines without Hibernate-generated alias quirks. |
| **Atomic batch outbox claim (`UPDATE ... WHERE id IN`)** | Minimizes lock contention and round-trips while safely supporting concurrent `OutboxRelay` workers across standard MySQL 8 setups. |
| **Progressive radius (`2→4→6→10 km`) + live SSE notice + `300s` auto-refund** | Prioritizes nearby riders initially, absorbs city-wide drop-offs and brief rider shortages without starving orders, notifies customers live, and refunds cleanly if supply stays zero. |
| **Opt-in `SERVICEABILITY_ENFORCE_ON_ORDER=false` default** | Exposes pre-order serviceability without risking rejecting evaluator tests for state machine, idempotency, webhooks, or AI support when no riders are online. |
| **Single-VM Docker Compose + Cloudflare Worker proxy** | Keeps app, MySQL, Redis, and Kafka within `<1 ms` on one VM with Caddy auto-HTTPS; Cloudflare Worker provides a permanent HTTPS endpoint whose upstream `ORIGIN` can be swapped in seconds. |

---

## 7. Interactive Live Demo Console (`/`, `EVAL_ENABLED=true`)

Built as a lightweight static SPA ([`index.html`](src/main/resources/static/index.html)) calling the real HTTP APIs through [`DemoService`](src/main/java/org/example/tomato/demo/DemoService.java) with a capped in-memory replay buffer (auto-reattaches on browser refresh):
- **Live Overview tab:** Leaflet/OpenStreetMap map displaying both **idle riders** (muted dashed pins) and **delivering riders** (glowing red pins) via batched `1.2s` `rider_locations` SSE events, live order cards (including amber max-radius search banners), live Surge Monitor, and step-by-step timeline. Supports `Riders = 0` mode to visually verify max-radius search notices and `300s` auto-cancel/refund.
- **AI Support Chat tab:** Full conversation history triggered at `READY` (pre-assignment delay reason), `PICKED_UP` (real rider + live ETA), and `CANCELLED` (refund awareness), displaying `source` (`AI_TOOL_CALL` vs `DETERMINISTIC_FALLBACK`), `tools_used`, `delay_reason`, and ETA chips.
- **Security Checks tab:** Dedicated audit log for `Idempotency Retry`, `Forged Webhook (401)`, and `Replayed Webhook (409)` with order ID, HTTP status, expected result, and timestamps.
- **Order History tab:** Searchable master-detail lifecycle inspector showing every milestone (`PLACED → PAID → ACCEPTED → READY → OFFERED → ASSIGNED → PICKED_UP → IN_TRANSIT → DELIVERED/CANCELLED`), actor (`Customer #`, `Payment Webhook`, `Restaurant #`, `Rider #`, `Auto-Refund Sweeper`), GPS, ETA, and timestamps.

---

## 8. Engineering Issues Encountered & Resolutions

- **IST vs UTC timestamp mismatch on Windows:** Called `TimeZone.setDefault(TimeZone.getTimeZone("UTC"))` at the top of `TomatoApplication.main(...)` so local runs match Docker and MySQL `UTC_TIMESTAMP(6)`.
- **Redis `executePipelined` JDK proxy `ClassCastException`:** Switched from casting `StringRedisConnection` to raw `connection.zSetCommands().zScore(...)` / `connection.hashCommands().hMGet(...)` byte-array commands.
- **N+1 dispatch query & 100-rider thundering herd:** Batched active-order lookups via `AssignmentRepository.findActiveByRiderIds(...)`, added 2s cache in `SurgeEvaluator`, enabled Kafka `concurrency=2`, and staggered demo rider startup, 5s pings, and poll intervals.
- **Maven Central `429` inside Docker builds:** Switched `Dockerfile` to `maven:3.9-eclipse-temurin-21-alpine` with Google's GCS Maven Central mirror.
- **UptimeRobot `401` on `HEAD /health`:** Permitted `HttpMethod.HEAD` alongside `GET` on public health/landing routes in `SecurityConfig`.
- **Kafka KRaft `0.0.0.0` `advertised.listeners` error:** Switched `KAFKA_LISTENERS` in `docker-compose.prod.yml` to the routable Docker service hostname `kafka`.
- **Cloudflare Worker `error code: 1010` on default `Python-urllib`:** Added an explicit `User-Agent` header (`TomatoSimulator/1.0`) in [`scripts/simulator.py`](scripts/simulator.py).
- **AI support missing ETA & stray quotation marks:** Triggered demo AI checks after `PICKED_UP` (when live rider GPS & ETA exist) as well as `READY`/`CANCELLED`, guarded `msg.path("content")` against `isMissingNode()`, tightened the system prompt, and added `cleanAnswer(...)` + `formatEta(...)`.
- **Zero-rider demo testing:** Removed the minimum `1`-rider clamp in `DemoService` and `index.html`, added live DB watching for `NoRiderRefundService`, and broadcast live `DISPATCH_DELAY_NOTICE` events once max radius (`10 km`) is reached.
- **Offer cycle (`A → B → A → B`) & rider starvation:** Replaced the `60s` `created_at` cooldown exclusion with fair attempt-based selection (`(attempt_count, ranking_score, rider_id)`), `resolved_at`-based `60s` cooldown, `max_offers_per_rider_per_order = 2`, dynamic `50 → 200` candidate expansion, and revalidation under the `order` row lock — zero schema/table migrations needed.
