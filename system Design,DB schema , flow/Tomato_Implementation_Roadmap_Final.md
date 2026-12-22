# Tomato Backend — Implementation Roadmap

Companion to the SRS. Build in order; check off a phase only after its acceptance tests pass. Proposed implementation choices are distinguished from the company's mandatory contract. No frontend is required.

## 1. End-to-end business flow

```mermaid
flowchart TD
 A[Customer creates order with idempotency key] --> B[PLACED / payment pending]
 B --> C[Signed payment webhook]
 C --> D[Payment succeeded]
 D --> E[Restaurant marks ACCEPTED]
 E --> F[Restaurant marks READY]
 F --> G[MySQL transaction saves order and outbox event]
 G --> H[Outbox relay publishes order.ready to Kafka]
 H --> I[Dispatch worker searches Redis GEO]
 I --> J{Eligible rider found?}
 J -- No --> K[Schedule retry]
 K --> I
 J -- Yes --> L[Create offer and reserve capacity in MySQL]
 L --> M{Accepted before 30 seconds?}
 M -- No --> N[Expire offer and release reservation]
 N --> I
 M -- Yes --> O[Atomic assignment and reservation conversion]
 O --> P[Rider marks PICKED_UP]
 P --> Q[Customer receives SSE location and ETA updates]
 Q --> R[Rider marks DELIVERED]
 R --> S[Release occupied capacity]
```

Rider location pings run independently every five seconds. Tracking starts before pickup and can report waiting/assignment status. Cancellation must invalidate outstanding offers and release any applicable capacity atomically. AI support reads authorized order and tracking data at any stage.

## 2. Architecture and technology choices

One Spring Boot deployable, organized by feature. MySQL/InnoDB is authoritative for orders, offers, assignments, payments and capacity. Redis holds latest locations, presence and optional availability hints. Kafka carries asynchronous dispatch events. SSE sends customer updates. Spring Security JWT handles roles. Spring AI or another tool-calling integration provides grounded support. Flyway manages migrations; Docker Compose runs local infrastructure; Testcontainers supports integration tests.

```text
Customer / Restaurant / Rider -> REST API -> Auth + feature modules -> MySQL
Rider location API -> Redis GEO + last-seen -> Tracking gateway -> SSE customer
Order READY -> MySQL outbox -> Kafka -> Dispatch worker -> Redis candidate search
Dispatch worker -> MySQL offer + reservation -> Rider polls offers
Rider accepts -> MySQL atomic assignment -> outbox -> tracking / cache updates
AI support -> authorized read-only tools -> order, location and delay data
```

Do not run dispatch inside the status HTTP request. Do not hold SQL locks during Redis searches, Kafka calls, AI calls or network I/O. No need for microservices, Kubernetes, a real payment gateway or full restaurant browsing for the core assignment.

## 3. Data model (final design)
Use the nine core tables in Tomato_Database_Schema_Final.md, with shared user/profile primary keys: users, restaurants, riders, orders, payments, payment_events, offers, assignments, outbox_events. The order holds its customer-scoped idempotency key and canonical request hash, dispatch_state and next_dispatch_at. Payment state comes from payments; active rider comes from assignments. Do not create separate idempotency_keys, dispatch_jobs, order_items or order_status_history tables for the core. Optional chat_messages is a separate V2 migration. The database document governs exact columns, constraints and locks.

## 4. Required API contract

| Method and path | Actor / purpose |
|---|---|
| POST /api/orders | Customer; Idempotency-Key header required |
| POST /api/orders/:id/status | Authorized restaurant, assigned rider or cancellation actor |
| POST /api/riders/:id/location | Matching rider; coordinates |
| POST /api/riders/:id/offers/:offerId/accept | Matching rider; atomic acceptance |
| GET /api/riders/:id/offers | Matching rider; pending offers |
| GET /api/orders/:id | Authorized order reader |
| GET /api/orders/:id/track | Authorized customer SSE stream |
| POST /api/payments/webhook | Signed mock payment provider |
| POST /api/support/ask | Authorized support question |
| POST /api/eval/actors | Evaluation-only actor provisioning, env flag |
| POST /api/auth/register | Customer registration |
| POST /api/auth/login | Authentication and JWT |
| GET /api/ops/delays | Admin-only delay view |
| GET /docs | OpenAPI documentation |

Required evaluation actor request: `{"riders": n, "restaurants": n, "customers": n, "near": {"lat": 30.7, "lng": 76.7}, "rider_capacity": 2}`. Response: `{"riders":[{"id":1,"token":"...","capacity":2}],"restaurants":[{"id":2,"token":"..."}],"customers":[{"id":3,"token":"..."}]}`. Offers response: `{"offers":[{"offer_id":1,"order_id":2}]}`. Order JSON must include `id`, `status`, `total`. Keep paths and these field names exact. Other payload fields follow Tomato_System_Design.md. Do not seek additional company clarification.

## 5. Build checklist by phase

### Phase 1 — Bootstrap and infrastructure
- [ ] Create public GitHub repository after brief unlocks.
- [ ] Initialize Spring Boot: web, validation, security, JPA, MySQL, Redis, Kafka, Flyway, OpenAPI, tests.
- [ ] Docker Compose for MySQL, Redis, Kafka; environment-based configuration; .env.example; gitignore secrets.
- [ ] Feature packages: auth, user, restaurant, order, payment, rider, dispatch, tracking, support, event, evaluation, common.
- [ ] Health check and /docs; consistent JSON errors (`code`, `message`, `timestamp`, `request_id`, optional `details`).
- [ ] Set `spring.jpa.open-in-view=false`, ignore unknown JSON fields globally, and configure Spring Security to permit `DispatcherType.ASYNC` for SSE.
- Verify: app starts, migrations run, dependencies reachable, docs accessible.

### Phase 1.5 — Early Deployment Smoke Test (Hosting Risk Mitigation)
- [ ] Deploy a bare app with MySQL, Redis, and Kafka right after Phase 1 to verify networking, Flyway migrations, health endpoint, and `/docs` before building feature complexity.

### Phase 2 — Auth and evaluation actors (M1)
- [ ] User roles CUSTOMER, RESTAURANT, RIDER, ADMIN; JWT issuance and verification; BCrypt password hashing, register/login endpoints, seeded admin from environment; secure privileged role provisioning.
- [ ] Resource ownership checks, not just role checks. Use Bearer tokens for test clients.
- [ ] Implement evaluation actor endpoint with environment flag, valid tokens, nearby rider/restaurant coordinates and requested capacity. Write eval riders into Redis `riders:geo` with `riders:last_seen` set to current server time (and initialize availability cache) upon creation so they can receive offers immediately; they go offline after 60 seconds without pings. Hash one random/configured password once and reuse that BCrypt hash for eval actors only to avoid slow provisioning.
- [ ] Disable evaluation provisioning outside evaluation deployment.
- Verify: valid tokens work; wrong role/owner rejected; disabled hook unavailable; exact response shape; eval riders immediately discoverable in Redis GEO and expire after 60s without pings.

### Phase 3 — Order creation and state machine (M2)
- [ ] DTOs, entities, repositories, service, controller; validate coordinates, restaurant and positive decimal total. Accept client-declared total for mock ordering; store immutably. Production would use trusted catalog pricing.
- [ ] POST /api/orders: transactionally insert PLACED order with unique customer/key and request hash, plus PENDING payment; scope key to customer; same key and same payload returns original order; changed payload returns conflict. On duplicate-key failure roll back and read winning order in a fresh transaction; never rely on check then insert.
- [ ] GET /api/orders/:id with ownership checks and required fields.
- [ ] State transition service: PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED. Payment gate on ACCEPTED; assigned rider required for pickup/delivery.
- [ ] Proposed cancellation policy: customer before acceptance; authorized restaurant/admin before pickup; no normal cancellation after pickup. Document and implement capacity cleanup when dispatch exists.
- [ ] Feature race test: concurrent duplicate `POST /api/orders` with same `Idempotency-Key` yield exactly one order; changed payload returns 409; illegal transitions and unauthorized access rejected.

### Phase 4 — Payments (M6)
- [ ] POST /api/payments/webhook; body `{"id":"evt_1","type":"payment.succeeded","data":{"order_id":1,"amount":500}}`.
- [ ] Read raw request bytes; parse `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>`; sign timestamp + '.' + raw body with secret.
- [ ] Constant-time signature comparison; reject malformed/forged signatures and stale timestamps (proposed tolerance 300 seconds).
- [ ] Configure deployment secret exactly `whsec_aiopen_r2_test` through env, not source code.
- [ ] Validate amount and order; transactionally record unique event ID and mark payment succeeded; duplicate event has no second effect. Return 409 on authenticated replay, 400 for malformed/stale or excessively future timestamp, 401 for forged HMAC; no repeated side effects.
- [ ] Feature race tests: forged, stale, repeated, wrong amount events; concurrent duplicate webhook deliveries; restaurant cannot accept unpaid order.

### Phase 5 — Rider locations (M3)
- [ ] POST /api/riders/:id/location; validate lat/lng and identity.
- [ ] Redis GEOADD riders:geo longitude latitude rider_id; sorted set riders:last_seen with timestamp scores; optional latest location metadata.
- [ ] GEOSEARCH centered on restaurant, ascending distance, configurable radius (start with 2 km as proposal). Filter riders silent for 60 seconds and capacity hints; expand candidate results when necessary.
- [ ] Periodic stale rider cleanup; recheck last_seen atomically before removing so a new ping is not lost. GEO members do not have individual TTLs.
- [ ] Do not write every ping to MySQL. Handle Redis failure without falsely claiming live location or dispatch eligibility.
- Verify: nearest rider order, offline exclusion, fresh ping recovery, concurrent pings.

### Phase 6 — Asynchronous events
- [ ] On READY transition, save order and order.ready outbox record in same SQL transaction.
- [ ] Relay polls every 250 ms (configurable 200–500 ms), claims with leases, publishes to Kafka outside transaction and marks published after broker acknowledgment; duplicates possible, consumers must be idempotent.
- [ ] Dispatch listener reads durable order dispatch_state/next_dispatch_at and invokes worker outside HTTP request.
- [ ] Retry transient failures with bounded backoff; log persistent failures and expose metrics. Reconcile READY unassigned orders after restart.
- Verify: HTTP request does not wait for rider search; broker outage does not lose READY event; duplicate events do not create duplicate offers.

### Phase 7 — Dispatch engine (M4; highest priority)
- [ ] READ COMMITTED plus consistent locking order order → offer → rider → assignment. Retry deadlocked transactions outside transaction boundary (three attempts with jitter). Use generated unique pending_order_id and active_order_id columns.
- [ ] Search Redis for nearest online candidate; exclude recently timed-out riders using persisted offer history; use MySQL to revalidate capacity.
- [ ] Offer creation transaction: lock order row; ensure READY/unassigned/no active offer; lock rider row; check occupied + reserved < capacity; reserve one slot; create PENDING offer expiring in 30 seconds; commit.
- [ ] GET offers returns only matching rider's pending unexpired offers with exact offer_id/order_id fields.
- [ ] Accept transaction: lock order, offer and rider in consistent order across all code paths; verify owner, active offer, READY, unassigned and current DB time < expires_at; convert reserved to occupied; insert unique assignment; mark offer ACCEPTED; write outbox; commit. Duplicate acceptance must not consume capacity twice.
- [ ] Expiry worker: select due offers via indexed expiry; transactionally recheck status/time, mark EXPIRED, release reservation once and schedule next candidate. No sleeping worker for 30 seconds.
- [ ] No candidate: durable retry with backoff; optional radius expansion documented. Never permanently drop an eligible READY order. Persist WAITING/next_dispatch_at on order. Capacity release and online recovery wake oldest eligible waiting orders immediately; keep scheduled fallback.
- [ ] Delivery/cancellation: atomically release occupied/reserved capacity exactly once and invalidate offers as applicable.
- [ ] Offline pending offer: cancel and release reservation. Offline assigned rider before pickup: revoke under order lock, release capacity and redispatch; serialize against pickup. After pickup flag for ops, do not auto-reassign.
- [ ] Refresh Redis hints after commit; cache is not authority; repair stale hints or fall back to SQL candidate validation.
- [ ] Feature race tests: parallel accept vs accept, accept vs expiry, cancellation vs accept, duplicate Kafka events, rider capacity 2 with 3 competing orders, pickup vs revocation, repeated delivery, restart recovery. Zero double assignment and capacity violations.

### Phase 8 — Live tracking and ETA (M5)
- [ ] GET /api/orders/:id/track returns text/event-stream after ownership validation.
- [ ] Send initial order snapshot; publish updates on status, assignment and rider pings; support reconnect with fresh snapshot, heartbeat, cleanup on disconnect and bounded buffers.
- [ ] Explicit 30-minute SseEmitter timeout and 15-second heartbeats; reconnect and cleanup. Single instance may use SseEmitter registry; multi-instance deployment needs shared event distribution (e.g. Redis Pub/Sub) and reconnect snapshot.
- [ ] ETA: Haversine distance, documented road-distance multiplier and average speed; before pickup include rider-to-restaurant plus restaurant-to-customer and any known wait; after pickup use rider-to-customer. Unknown/stale data yields unavailable ETA rather than fabricated precision.
- [ ] Example event: {order_id,status,rider_location,eta_seconds,timestamp}. Never expose unrelated rider/customer data.
- Verify: two customers receive only their own order updates; movement changes ETA; disconnect cleanup; delivered/cancelled terminal event.

### Phase 9 — AI support (M7)
- [ ] POST /api/support/ask; proposed body order_id and question.
- [ ] Read-only tools: getOrderStatus, getTrackingSnapshot, getDelayReason; enforce authenticated ownership inside tools, not just prompt.
- [ ] Classify delay using observed facts (all 7 reasons): `PAYMENT_PENDING`, `RESTAURANT_DELAY` (only if known threshold exceeded), `NO_RIDER_AVAILABLE`, `OFFER_TIMEOUT`, `RIDER_OFFLINE`, `DELIVERY_DELAY`, `UNKNOWN`.
- [ ] Expose admin-only paginated GET /api/ops/delays using shared delay classifier and evidence.
- [ ] Model must call tools for order facts; use structured facts and deterministic fallback if model unavailable or unsupported claims occur. Do not invent traffic or status.
- Verify: where is my order, why late, unknown data, cross-customer request, model outage.

### Phase 10 — End-to-end integration verification and simulator (G1/G2)
- [ ] Feature-level race tests are written alongside each feature (Phases 3, 4, 5, 6, 7) rather than deferred here. This phase verifies the full suite together with Testcontainers (real MySQL/Redis/Kafka) and runs the simulator.
- [ ] Simulator provisions actors, sends pings every five seconds, creates orders with unique keys, signs payment webhooks, advances restaurant states, polls and accepts offers, simulates pickup and delivery.
- [ ] Good-to-have scenario: 200 orders and 100 moving riders. Evaluation scenario: 300 orders in 120 seconds, 100 riders. Riders must finish deliveries to free capacity (100 x 2 = 200 simultaneous slots).
- [ ] Record offer latency, assignment latency, timeout retries, p95 API latency, error rate, SSE delay, duplicate assignments and capacity violations.
- Verify: zero correctness violations; report actual measured results, not assumed throughput.

### Phase 11 — Deployment and submission
- [ ] Deploy app, MySQL, Redis, Kafka; verify networking and persistent storage.
- [ ] Set JWT secret, payment secret, evaluation flag, AI key, dispatch settings using env variables.
- [ ] Ensure SSE proxy buffering disabled and connection timeouts suitable; test deployed endpoints with simulator.
- [ ] Public repository, README with setup, architecture, exact API examples, SSE contract, assumptions, concurrency explanation, test commands and measured results.
- [ ] Check /docs and exact evaluation hooks on deployed URL. Do not commit secrets.

### Phase 12 — Optional bonuses (only after core passes)
- [ ] Route-aware batching: two compatible orders, capacity respected, route/ETA impact evaluated.
- [ ] Surge-aware assignment: use demand and available supply metrics, document scoring.
- [ ] Rate limiting: per actor/token (never by IP alone, since evaluator simulators typically send all traffic from one address); location limits allow normal five-second pings and reasonable bursts.

### Phase 13 — Optional portfolio extension (after mandatory and scored bonuses)
- [ ] Add WebSocket/STOMP gateway using common tracking events; keep SSE endpoint unchanged.
- [ ] Authenticate STOMP CONNECT JWT, validate subscriptions, use private server destinations for chat and offers; revoke access on reassignment and terminal states.
- [ ] Optional V2 chat migration; durable message history and read receipts, message authorization, rate limits, reconnect.
- [ ] Verify unauthorized subscriptions, stale rider access, reconnect, duplicate event handling and SSE unaffected. Chat is not an explicitly scored bonus.

## 6. Walkthrough preparation

**Double assignment:** order lock plus unique assignment constraint, rider capacity validation and reservation conversion in same SQL transaction. Redis only narrows candidate search.

**Late acceptance:** compare authoritative database time with offer expiry while holding the same locks used by expiry worker. Reject expired offers even if cleanup has not run. Exactly one transition wins; retries cannot release or consume capacity twice.

**Location scaling:** Redis GEO stores latest coordinate per rider; last-seen sorted set tracks presence. N active riders generate N/5 updates per second; 10,000 riders generate 2,000 updates/sec. Avoid MySQL ping writes; measure actual throughput.

**Failure recovery:** outbox prevents lost READY events, duplicate consumers are idempotent, durable retries recover after restart, MySQL remains authoritative when cache is stale.

## 7. Implementation assumptions

The brief is final; adopt payloads and policies in Tomato_System_Design.md. AI provider and deployment provider remain implementation choices. No performance guarantee until tests run.

## 8. Evaluation mapping

M1 API/auth 10; M2 state/idempotency 15; M3 locations 10; M4 dispatch 20; M5 tracking/ETA 15; M6 payments 10; M7 AI 10; engineering/tests/deployment 10. Total 100, bonus up to 30. Prioritize correctness and deployed mandatory features over optional UI.
