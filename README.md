# Tomato — Food-Delivery Backend

Spring Boot modular monolith backend for food delivery supporting 50,000 orders/day in one city with JWT auth, idempotent order creation, signed payment webhooks, Redis GEO rider tracking, transactional outbox + Kafka asynchronous dispatch, MySQL InnoDB row-locked assignments, SSE live tracking with ETA, grounded AI support, and all 3 bonus features (per-actor rate limiting, route-aware batching, surge-aware assignment).

## Stack
- **Java 17+ (compiled on JDK 21) / Spring Boot 4.2.1** (`webmvc`, `data-jpa`, `security`, `validation`, `actuator`, `data-redis`, `kafka`, `flyway`)
- **MySQL 8.0.16+ (InnoDB, UTC, `READ_COMMITTED`)** — authoritative 9-table schema managed by Flyway (`V1__initial_schema.sql`, `ddl-auto=validate`)
- **Redis 7** — `riders:geo` (GEO sorted set), `riders:last_seen` (server ms timestamps), `rider:{id}:availability` (advisory cache), `tracking:events` (Pub/Sub SSE fanout)
- **Apache Kafka** — asynchronous dispatch & tracking events (`tomato.dispatch.events`, 3 partitions, pre-created via `KafkaTopicConfig`)
- **OpenAPI / Swagger UI** — `/docs`
- **Live Demo Console** — `/` *(zero-dependency built-in UI powered by SSE when `EVAL_ENABLED=true`)*

## Quick Start (Local)
1. Copy `.env.example` to `.env` and fill in your local values (`.env` is gitignored and auto-loaded via `spring.config.import=optional:file:.env[.properties]`).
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
   - **Health Check:** `GET http://localhost:8080/health` and `GET http://localhost:8080/actuator/health`

## Build & Test
```bash
# Unit & feature-level race tests (no Docker required) — 46/46 passing
./mvnw -Dtest="!TomatoApplicationTests,!LiveStackRaceIntegrationTest" test

# Real multi-threaded concurrency tests against live MySQL + Redis + Kafka (G1)
TOMATO_LIVE_TESTS=true ./mvnw -Dtest=LiveStackRaceIntegrationTest test

# Load & moving-rider simulator (G2)
python scripts/simulator.py --base-url http://localhost:8080 --orders 200 --riders 100 --customers 100 --restaurants 10 --duration 120
python scripts/simulator.py --base-url http://localhost:8080 --orders 300 --riders 100 --customers 200 --restaurants 10 --duration 120

# Build container image
docker build -t tomato-backend .
```

## Required Environment Variables (Deployment)
| Variable | Purpose | Evaluation Value / Notes |
|---|---|---|
| `DB_URL` | MySQL 8 JDBC URL (`serverTimezone=UTC&connectionTimeZone=UTC`) | Hosted MySQL URL |
| `DB_USERNAME` / `DB_PASSWORD` | MySQL credentials | From secret manager |
| `REDIS_HOST` / `REDIS_PORT` / `REDIS_PASSWORD` | Redis connection | Hosted Redis |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address(es) | Hosted Kafka |
| `JWT_SECRET` | HS256 signing key (32+ bytes) | Strong random secret |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 webhook secret | `whsec_aiopen_r2_test` |
| `EVAL_ENABLED` | Enables `POST /api/eval/actors` & live demo `/` | `true` on evaluation deployment only |
| `AI_ENABLED` | Enables live LLM calls on `/api/support/ask` | `true` (falls back deterministically on failure) |
| `AI_API_KEY` | OpenAI-compatible or Gemini API key | From secret manager |
| `AI_MODEL` | Model name | e.g. `gemini-3.5-flash-lite` |
| `AI_BASE_URL` | Full chat completions URL | e.g. `https://generativelanguage.googleapis.com/v1beta/openai/chat/completions` |

## API Contract
| Method | Path | Actor | Description |
|---|---|---|---|
| `POST` | `/api/auth/register` | Public | Register a `CUSTOMER` account |
| `POST` | `/api/auth/login` | Public | Login & issue JWT bearer token |
| `POST` | `/api/orders` | Customer | Create order idempotently (`Idempotency-Key` header required) |
| `GET` | `/api/orders/:id` | Authorized | Order JSON (`id`, `status`, `total`, `payment_status`, `dispatch_state`, timestamps) |
| `POST` | `/api/orders/:id/status` | Authorized | `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` & cancellation rules |
| `POST` | `/api/riders/:id/location` | Matching Rider | Atomic Redis GEO + `last_seen` Lua upsert |
| `GET` | `/api/riders/:id/offers` | Matching Rider | `{"offers":[{"offer_id":...,"order_id":...}]}` (pending & unexpired only) |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | Matching Rider | Atomic accept with DB clock check |
| `GET` | `/api/orders/:id/track` | Authorized | SSE `text/event-stream` (status, rider GPS, Haversine ETA) |
| `POST` | `/api/payments/webhook` | Signed Provider | Raw-body HMAC-SHA256 `X-Signature: t=<sec>,v1=<hex>` |
| `POST` | `/api/support/ask` | Authorized | Grounded AI support via 3 read-only authorized tools |
| `GET` | `/api/ops/delays` | Admin | Paginated delay classification (`reason` filter, 7 canonical reasons) |
| `GET` | `/api/ops/surge` | Admin | Live surge ratio, level, effective search radius & batch bonus |
| `POST` | `/api/eval/actors` | Env-gated | Returns `404` when `EVAL_ENABLED=false`; seeds riders in Redis GEO immediately |
| `GET` | `/docs` | Public | OpenAPI Swagger UI |

## Live Tracking Protocol (SSE)
```bash
curl -N -H "Authorization: Bearer <JWT>" https://<host>/api/orders/<ORDER_ID>/track
```
- Initial `SNAPSHOT` event emitted immediately, followed by `STATUS_UPDATE`, `ASSIGNMENT_UPDATE`, and `LOCATION_UPDATE` events.
- Sample payload:
  ```json
  {"type":"LOCATION_UPDATE","order_id":1001,"status":"PICKED_UP","dispatch_state":"ASSIGNED","assigned_rider_id":501,"rider_location":{"lat":30.7046,"lng":76.7179},"eta_seconds":420,"timestamp":"2026-12-22T10:30:00Z"}
  ```
- 15-second comment heartbeats, 30-minute timeout, `X-Accel-Buffering: no`, `spring.jpa.open-in-view=false`, and `DispatcherType.ASYNC` permitted in Spring Security.
- ETA uses Haversine distance × road factor (1.3) ÷ average speed (25 km/h): `rider → restaurant → customer` before pickup, `rider → customer` after pickup; `null` if rider location is missing/stale or order is terminal.

## Unified Error Envelope
```json
{
  "code": "OFFER_EXPIRED",
  "message": "The offer has expired.",
  "timestamp": "2026-12-22T10:30:00Z",
  "request_id": "req-123e4567",
  "details": {}
}
```
Delay reasons (7 canonical): `PAYMENT_PENDING`, `RESTAURANT_DELAY`, `NO_RIDER_AVAILABLE`, `OFFER_TIMEOUT`, `RIDER_OFFLINE`, `DELIVERY_DELAY`, `UNKNOWN`.

## Bonus Features Implemented (3/3)
1. **Per-Actor Rate Limiting** (`ActorRateLimitFilter`) — keyed strictly by authenticated JWT `userId` (never IP alone, so single-IP simulators are never blocked). Generous limits for 5s location pings (60/min), returns `429` with `Retry-After`.
2. **Route-Aware Batching** (`RouteBatchingEvaluator`) — batches up to 2 compatible orders per rider when pickup detour ≤ 1.5 km, drop-off distance ≤ 2.5 km, and extra route detour ≤ 3.0 km, with a ranking bonus so on-route riders win ties.
3. **Surge-Aware Assignment** (`SurgeEvaluator` + `GET /api/ops/surge`) — computes `waiting_orders / online_riders` outside SQL locks and expands search radius (`2 → 3 → 4 km`, capped at `6 km`) and batch bonus (`0.5 → 0.8 → 1.2 km`) under `MODERATE`/`HIGH` surge without relaxing capacity or assignment invariants.

## Walkthrough Design Answers
- **How double assignment is prevented:** Every dispatch mutation acquires MySQL row locks in a strict global order (`order → offer → rider → assignment`) under `READ_COMMITTED`. Capacity reservation runs an atomic SQL conditional update (`occupied_capacity + reserved_capacity < capacity`). Two MySQL STORED generated unique columns (`uk_pending_order`, `uk_active_order`) enforce at most one pending offer and one active assignment per order at the database level. Redis only narrows candidate search — it never makes the final assignment decision.
- **What happens when a rider accepts after the 30s timeout:** Both acceptance and the expiry sweep contend on the same `order` + `offer` row locks and compare against authoritative MySQL `UTC_TIMESTAMP(6)` inside the transaction (`dbNow < expires_at`). A late accept is rejected with `409 OFFER_EXPIRED` even if the background sweep hasn't run yet. Duplicate acceptance of an already-`ACCEPTED` offer returns the existing assignment idempotently without double-consuming capacity.
- **How location writes scale:** Rider GPS pings write directly to Redis via an atomic Lua script (`GEOADD riders:geo` + `ZADD riders:last_seen`), never creating a SQL row per ping. `N` active riders generate `N / 5` Redis writes/sec (100 riders = 20 writes/s; 10,000 riders = 2,000 writes/s). Stale riders silent for 60s are filtered at query time and removed atomically via Lua only if no fresh ping arrived in the meantime.
