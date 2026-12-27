# Tomato — Food-Delivery Backend

Spring Boot modular monolith backend for food delivery supporting 50,000 orders/day in one city with JWT auth, idempotent order creation, signed payment webhooks, Redis GEO rider tracking, transactional outbox + Kafka asynchronous dispatch, MySQL InnoDB row-locked assignments, SSE live tracking with ETA, grounded AI support, pre-order serviceability, auto-cancel/refund, and all 3 bonus features (per-actor rate limiting, route-aware batching, surge-aware assignment).

- **Live Deployment (Stable HTTPS Proxy → Oracle Cloud Mumbai VM):** `https://tomato-api.asmehta668.workers.dev`
- **Live Demo Console:** `https://tomato-api.asmehta668.workers.dev/` *(powered by SSE when `EVAL_ENABLED=true`)*
- **Swagger / OpenAPI Docs:** `https://tomato-api.asmehta668.workers.dev/docs` *(raw spec: `/v3/api-docs`)*
- **Health Check:** `https://tomato-api.asmehta668.workers.dev/health` *(accepts `GET` and `HEAD`)*
- **Architecture & Trade-offs:** See [`ARCHITECTURE.md`](ARCHITECTURE.md)

## Stack
- **Java 17+ (compiled on JDK 21) / Spring Boot 4.2.1** (`webmvc`, `data-jpa`, `security`, `validation`, `actuator`, `data-redis`, `kafka`, `flyway`)
- **MySQL 8.4 (InnoDB, UTC, `READ_COMMITTED`)** — 9-table schema managed by Flyway (`V1__initial_schema.sql` + `V2__AllowRefundedPaymentStatus.java`, `ddl-auto=validate`)
- **Redis 7** — `riders:geo` (GEO sorted set), `riders:last_seen` (server ms timestamps), `rider:{id}:availability` (advisory cache), `tracking:events` (Pub/Sub SSE fanout)
- **Apache Kafka 3.9** — asynchronous dispatch & tracking events (`tomato.dispatch.events`, 2 partitions, pre-created via `KafkaTopicConfig`)
- **Caddy 2** — automatic Let's Encrypt HTTPS with unbuffered SSE (`flush_interval -1`)

## Quick Start (Local)
1. Copy [`.env.example`](.env.example) to `.env` and fill in your local values (`.env` is gitignored and auto-loaded via `spring.config.import=optional:file:.env[.properties]`).
2. Start MySQL, Redis, and Kafka:
   ```bash
   docker compose up -d
   ```
3. Run the application:
   ```bash
   ./mvnw spring-boot:run
   ```
4. Verify:
   - **Live Demo Console:** `http://localhost:8080/` *(requires `EVAL_ENABLED=true`)*
   - **Swagger API Docs:** `http://localhost:8080/docs`
   - **Health Check:** `GET http://localhost:8080/health`

## Production Deployment (Single VM — Oracle / AWS / Azure)
Runs **Tomato (`1.5 GB` heap + G1GC) + MySQL 8.4 + Redis 7 + Kafka 3.9 + Caddy HTTPS** on one internal Docker network (`<1 ms` latency):
1. Open TCP ports `80` and `443` in your cloud firewall and VM `iptables`.
2. Copy [`.env.prod.example`](.env.prod.example) to `.env.prod` and fill in `TOMATO_DOMAIN` (e.g. `<ip-with-dashes>.sslip.io`), strong `DB_PASSWORD`, `MYSQL_ROOT_PASSWORD`, `JWT_SECRET`, and optional Gemini `AI_API_KEY`.
3. Launch:
   ```bash
   docker compose -f docker-compose.prod.yml --env-file .env.prod up -d --build
   docker compose -f docker-compose.prod.yml --env-file .env.prod ps
   ```

## Test Logins & Actor Provisioning
No hardcoded passwords are committed to this repository.
- **Customer account (self-signup):** `POST /api/auth/register` → `POST /api/auth/login`
- **Admin account (optional seed):** Set `ADMIN_EMAIL` and `ADMIN_PASSWORD` in your environment; `AdminSeeder` creates the `ADMIN` account on startup if absent.
- **Automated test actors (`RIDER`, `RESTAURANT`, `CUSTOMER`):** Enable `EVAL_ENABLED=true` and call:
  ```bash
  curl -X POST https://tomato-api.asmehta668.workers.dev/api/eval/actors \
    -H "Content-Type: application/json" \
    -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":30.7046,"lng":76.7179},"rider_capacity":2}'
  ```
  Returns fresh JWT tokens for every created actor and immediately seeds riders into Redis GEO.

## Build & Test
```bash
# Unit & feature-level race tests (no Docker required) — 62/62 passing
./mvnw -Dtest="!TomatoApplicationTests,!LiveStackRaceIntegrationTest" test

# Real multi-threaded concurrency tests against live MySQL + Redis + Kafka (G1)
TOMATO_LIVE_TESTS=true ./mvnw -Dtest=LiveStackRaceIntegrationTest test

# Load & moving-rider simulator (G2)
python scripts/simulator.py --base-url https://tomato-api.asmehta668.workers.dev --orders 200 --riders 100 --customers 100 --restaurants 10 --duration 120
python scripts/simulator.py --base-url http://localhost:8080 --orders 300 --riders 100 --customers 200 --restaurants 10 --duration 120
```

## Feature Status
| Req | Feature | Status | Notes |
|---|---|---|---|
| **M1** | Auth, roles (JWT), validation, error envelope, `/docs` | Done & Live | `CUSTOMER`, `RESTAURANT`, `RIDER`, `ADMIN`; unified error envelope |
| **M2** | Order state machine & idempotent creation | Done & Live | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + cancel rules |
| **M3** | Rider locations (Redis GEO) & 60s offline detection | Done & Live | Atomic Lua upsert + pipelined search + stale-safe removal |
| **M4** | Async Kafka dispatch, 30s timeout, zero double-assign/overload | Done & Live | Outbox → Kafka (`concurrency=2`) → row locks + unique generated keys |
| **M5** | Live tracking (SSE) with updating ETA | Done & Live | `GET /api/orders/:id/track`, Redis Pub/Sub, `open-in-view=false` |
| **M6** | Signed payment webhook (`whsec_aiopen_r2_test`) | Done & Live | Raw-body HMAC-SHA256, forged `401`, replay `409` |
| **M7** | Grounded AI support + 7 delay reasons | Done & Live | Tools: `getOrderStatus`, `getTrackingSnapshot`, `getDelayReason` |
| **G1** | Concurrency / race integration tests | Done | 62 unit/race tests (incl. 10 attempt-based dispatch tests) + `LiveStackRaceIntegrationTest` |
| **G2** | Moving-rider simulator script | Done | `scripts/simulator.py` (stdlib-only Python) |
| **Bonus 1** | Route-aware batching (up to 2 orders/rider) | Done & Live | `RouteBatchingEvaluator` |
| **Bonus 2** | Surge-aware assignment + delay notices | Done & Live | `SurgeEvaluator` + `GET /api/ops/surge` |
| **Bonus 3** | Per-actor rate limiting (never IP-only) | Done & Live | `ActorRateLimitFilter` keyed by JWT `userId` |
| **Extra** | Pre-order serviceability check | Done & Live | `GET /api/orders/serviceability` (enforcement opt-in via env flag) |
| **Extra** | No-rider auto-cancel & refund (`300s`) | Done & Live | `NoRiderRefundService` + `PaymentStatus.REFUNDED` + live SSE notice |
| **Extra** | Live Demo Console with resume/reattach & Stop Demo | Done & Live | `/` with Leaflet map, capped `<1 MB` replay buffer |

## Required Environment Variables
| Variable | Purpose | Evaluation Value / Notes |
|---|---|---|
| `DB_URL` | MySQL 8 JDBC URL (`serverTimezone=UTC&connectionTimeZone=UTC`) | Internal `mysql:3306` on single VM |
| `DB_USERNAME` / `DB_PASSWORD` | MySQL credentials | Strong random values |
| `REDIS_HOST` / `REDIS_PORT` / `REDIS_PASSWORD` / `REDIS_SSL` | Redis connection | Internal `redis:6379` on single VM |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address(es) | Internal `kafka:29092` on single VM |
| `JWT_SECRET` | HS256 signing key (32+ bytes) | Strong random secret |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 webhook secret | `whsec_aiopen_r2_test` |
| `EVAL_ENABLED` | Enables `POST /api/eval/actors` & live demo `/` | `true` on evaluation deployment |
| `SERVICEABILITY_ENFORCE_ON_ORDER` | Hard-block unserviceable `POST /api/orders` | `false` (default, eval-safe) |
| `DISPATCH_NO_RIDER_CANCEL_SECONDS` | Auto-cancel & refund timeout | `300` |
| `DISPATCH_EXCLUSION_WINDOW_SECONDS` | Cooldown after offer expiry/cancel (measured from `resolved_at`) | `60` |
| `DISPATCH_MAX_OFFERS_PER_RIDER_PER_ORDER` | Max offers per rider per order (prevents starvation & offer cycles) | `2` |
| `AI_ENABLED` / `AI_API_KEY` / `AI_MODEL` / `AI_BASE_URL` | OpenAI/Gemini tool-calling support | Optional; falls back deterministically |

## API Contract
| Method | Path | Actor | Description |
|---|---|---|---|
| `POST` | `/api/auth/register` | Public | Register a `CUSTOMER` account |
| `POST` | `/api/auth/login` | Public | Login & issue JWT bearer token |
| `GET` | `/api/orders/serviceability` | Authenticated | Pre-order distance, online rider count, surge level & ETA |
| `POST` | `/api/orders` | Customer | Create order idempotently (`Idempotency-Key` header required) |
| `GET` | `/api/orders/:id` | Authorized | Order JSON (`id`, `status`, `total`, `payment_status`, `dispatch_state`, timestamps) |
| `POST` | `/api/orders/:id/status` | Authorized | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` & cancellation rules |
| `POST` | `/api/riders/:id/location` | Matching Rider | Atomic Redis GEO + `last_seen` Lua upsert |
| `GET` | `/api/riders/:id/offers` | Matching Rider | `{"offers":[{"offer_id":...,"order_id":...}]}` (pending & unexpired only) |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | Matching Rider | Atomic accept with DB clock check |
| `GET` | `/api/orders/:id/track` | Authorized | SSE `text/event-stream` (status, rider GPS, Haversine ETA) |
| `POST` | `/api/payments/webhook` | Signed Provider | Raw-body HMAC-SHA256 `X-Signature: t=<sec>,v1=<hex>` |
| `POST` | `/api/support/ask` | Authorized | Grounded AI support via `getOrderStatus`, `getTrackingSnapshot`, `getDelayReason` |
| `GET` | `/api/ops/delays` | Admin | Paginated delay classification (`reason` filter, 7 canonical reasons) |
| `GET` | `/api/ops/surge` | Admin | Live surge ratio, level, radius, batch bonus & delay notice |
| `POST` | `/api/eval/actors` | Env-gated | Returns `404` when `EVAL_ENABLED=false`; seeds riders in Redis GEO immediately |
| `GET` | `/docs` | Public | OpenAPI Swagger UI |

## Live Tracking Protocol (SSE)
```bash
curl -N -H "Authorization: Bearer <JWT>" https://tomato-api.asmehta668.workers.dev/api/orders/<ORDER_ID>/track
```
- Initial `SNAPSHOT` event emitted immediately, followed by `STATUS_UPDATE`, `ASSIGNMENT_UPDATE`, and `LOCATION_UPDATE` events.
- 15-second comment heartbeats, 30-minute timeout, `X-Accel-Buffering: no`, `spring.jpa.open-in-view=false`, and `DispatcherType.ASYNC` permitted.
- ETA uses Haversine distance × road factor (`1.3`) ÷ average speed (`25 km/h`): `rider → restaurant → customer` before pickup, `rider → customer` after pickup.

## Unified Error Envelope
```json
{
  "code": "OFFER_EXPIRED",
  "message": "The offer has expired.",
  "timestamp": "2026-12-26T07:03:00Z",
  "request_id": "req-123e4567",
  "details": {}
}
```
Canonical 7 delay reasons: `PAYMENT_PENDING`, `RESTAURANT_DELAY`, `NO_RIDER_AVAILABLE`, `OFFER_TIMEOUT`, `RIDER_OFFLINE`, `DELIVERY_DELAY`, `UNKNOWN`.

## Walkthrough Design Answers
- **How double assignment is prevented:** Every dispatch mutation acquires MySQL row locks in a strict global order (`order → offer → rider → assignment`) under `READ_COMMITTED`. Capacity reservation runs an atomic conditional SQL update (`occupied_capacity + reserved_capacity < capacity`). Two MySQL STORED generated unique columns (`uk_pending_order`, `uk_active_order`) enforce at most one pending offer and one active assignment per order at the database level. Redis only narrows candidate search.
- **What happens when a rider accepts after the 30s timeout:** Both acceptance and the expiry sweep lock the same `order` + `offer` rows and compare against MySQL `UTC_TIMESTAMP(6)` (`dbNow < expires_at`). Late accepts are rejected with `409 OFFER_EXPIRED` even before the sweep runs; duplicate accepts of an already-`ACCEPTED` offer return the existing assignment idempotently. Expired offers enter a `60s` post-expiry cooldown (`resolved_at`), and dispatch ranks candidates fairly by `(attempt_count, ranking_score, rider_id)` with `max_offers_per_rider_per_order = 2` so riders never starve or loop `A → B → A → B`.
- **How location writes scale:** Rider GPS pings write straight to Redis via an atomic Lua script (`GEOADD riders:geo` + `ZADD riders:last_seen`), never creating a SQL row per ping. `100` riders = `20` Redis writes/sec; `10,000` riders = `2,000` writes/sec. Stale riders silent for 60s are filtered at query time and removed atomically via Lua.

## AI Usage Log
- **Tools used:** Antigravity coding assistant (Gemini) for architecture drafting, iterative Spring Boot implementation, unit/race test scaffolding, Live Demo UI (`index.html`), Dockerfile/Compose production setup, and cloud troubleshooting; Google AI Studio (`gemini-3.5-flash-lite`) as the runtime LLM behind `/api/support/ask` (with deterministic fallback).
- **Key areas assisted & verified:**
  - Scaffolding M1–M7 modules, Flyway `V1`/`V2`, bonus features (batching, surge, per-actor rate limiting), serviceability, and no-rider auto-cancel/refund.
  - Debugging real production issues: Hibernate 7 `FOR UPDATE OF <alias>` on TiDB, missing `FOR UPDATE SKIP LOCKED`, IST/UTC mismatch, Redis `executePipelined` JDK proxy cast, Render `429` Maven mirror, Render `512 MB` Metaspace OOM, UptimeRobot `HEAD /health`, N+1 dispatch query, 100-rider thundering herd, and Oracle KRaft listener configuration.
  - Automated verification: `62/62` unit & race tests passing (including 10 fair attempt-based dispatch scenarios); live end-to-end contract audit verified both directly on the Oracle VM (`459 ms` dispatch latency) and through the Cloudflare Worker proxy (`https://tomato-api.asmehta668.workers.dev`, `1,525 ms` end-to-end including public proxy RTT); git history scanned (`0` secrets committed).
