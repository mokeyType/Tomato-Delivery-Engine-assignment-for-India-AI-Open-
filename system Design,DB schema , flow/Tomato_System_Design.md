# Tomato — Final System Design, API Contract and Workflows
Design baseline | 22 December 2026

## 1. Documentation map
- Tomato_SRS_Final.md: company requirements, priorities, non-functional targets, exact evaluation hooks.
- Tomato_System_Design.md (this file): architecture, APIs, business flows and engineering decisions.
- Tomato_Database_Schema_Final.md: authoritative nine-table LLD, SQL migration, indexes, Redis keys, transaction rules; optional chat migration.
- Tomato_Implementation_Roadmap_Final.md: phased build/test/deploy checklist.

Use these versions together. The company brief takes precedence over implementation decisions. No further clarification from the company is planned.

## 2. Architecture
Java + Spring Boot modular monolith, Spring Security JWT, Spring Data JPA/MySQL InnoDB, Flyway, Redis GEO, Apache Kafka, SSE, optional WebSocket/STOMP, Spring AI or equivalent tool-calling model, Springdoc OpenAPI at /docs, Docker Compose, JUnit and Testcontainers. Deploy a single application with separate infrastructure; no microservices needed.

```mermaid
flowchart LR
 C[Customer] --> REST[REST and JWT]
 R[Restaurant] --> REST
 D[Rider] --> REST
 REST --> O[Orders and payments]
 O --> SQL[(MySQL)]
 O --> OUT[Transactional outbox]
 OUT --> K[Kafka]
 K --> W[Dispatch worker]
 W --> G[(Redis GEO and presence)]
 W --> SQL
 REST --> L[Rider location]
 L --> G
 L --> T[Tracking and ETA]
 K --> T
 T --> S[SSE]
 S --> C
 T --> WS[Optional WebSocket STOMP]
 C <--> WS
 D <--> WS
 WS --> CH[Optional chat]
 CH --> SQL
 REST --> AI[AI support and ops]
 AI --> TOOLS[Authorized read-only data tools]
 TOOLS --> SQL
 TOOLS --> G
```

## 3. Modules
| Package | Responsibility |
|---|---|
| auth/user | Identity, JWT, BCrypt, register/login, role and owner authorization |
| restaurant | Profile and restaurant location |
| order | Order creation, idempotency, legal status transitions, cancellations |
| payment | HMAC verification, replay defense, payment gate |
| rider | Rider profiles, capacity, location and presence |
| dispatch | Nearest-candidate discovery, offers, expiry, retry, assignment |
| event | Transactional outbox, Kafka producer/consumer |
| tracking | Shared snapshot, ETA, SSE, optional WebSocket |
| support/ops | Tool calling, grounded answer and delay classification |
| evaluation | Exact environment-gated test hook |
| common/config | Validation, consistent errors, infrastructure configuration |
| chat (optional) | Authorized conversation persistence and notification |

## 4. API contract
All authenticated REST requests use Authorization: Bearer <JWT>. IDs are numeric BIGINT in our chosen implementation; tokens are strings. JSON fields use snake_case. Preserve all company paths and exact hook field names.

| Method / path | Actor | Request / behavior |
|---|---|---|
| POST /api/auth/register | Public | email, password, name; CUSTOMER only |
| POST /api/auth/login | Public | email, password; returns token and identity |
| POST /api/orders | Customer | Idempotency-Key required; JSON below |
| GET /api/orders/:id | Authorized actor | id, status, total, payment_status; dispatch/assignment details as authorized |
| POST /api/orders/:id/status | Owning restaurant, assigned rider, authorized cancellation actor | {"status":"READY"} |
| POST /api/riders/:id/location | Matching rider | {"lat":30.7046,"lng":76.7179} |
| GET /api/riders/:id/offers | Matching rider | exact offers response below |
| POST /api/riders/:id/offers/:offerId/accept | Matching rider | no body; atomic accept |
| GET /api/orders/:id/track | Owning customer | SSE text/event-stream |
| POST /api/payments/webhook | Signed provider | exact contract below |
| POST /api/support/ask | Customer | {"order_id":1001,"question":"Where is my order?"} |
| GET /api/ops/delays | Admin | paginated, reason filter, status and evidence |
| POST /api/eval/actors | Evaluation-only | env flag, exact contract below |
| GET /docs | Documentation | OpenAPI UI |

Create order:
```json
{"restaurant_id":101,"total":500,"delivery_location":{"lat":30.7046,"lng":76.7179}}
```
Response includes:
```json
{"id":1001,"status":"PLACED","total":500,"payment_status":"PENDING"}
```
Customer identity comes from JWT. Validate coordinates, decimal scale and positive total; store immutable mock total. No catalog or items in scope; production would use trusted server-side price computation.

Evaluation actor setup request:
```json
{"riders":100,"restaurants":10,"customers":200,"near":{"lat":30.7046,"lng":76.7179},"rider_capacity":2}
```
Response example (arrays contain requested actor counts):
```json
{"riders":[{"id":501,"token":"rider-token","capacity":2}],"restaurants":[{"id":101,"token":"restaurant-token"}],"customers":[{"id":201,"token":"customer-token"}]}
```
Create valid roles, profile IDs, nearby coordinates and tokens. Immediately write eval riders into Redis `riders:geo` at their seeded nearby coordinates and set `riders:last_seen` to the current server receive time (ms), along with `rider:{id}:availability`, so they can receive offers immediately; they go offline automatically after 60 seconds without fresh pings. Turn off this hook outside isolated evaluator deployment. Keep admin provisioning separate, with environment credentials.

Offers response:
```json
{"offers":[{"offer_id":501,"order_id":1001}]}
```
Only PENDING, unexpired offers for that rider.

Webhook body:
```json
{"id":"evt_1","type":"payment.succeeded","data":{"order_id":1001,"amount":500}}
```
Header: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>.
Set evaluation deployment secret to whsec_aiopen_r2_test via environment. Compare decoded HMAC bytes in constant time using raw body; reject malformed/stale/future beyond tolerance with 400, forged with 401, repeated event ID with 409. Store and validate amount, lock payment/order and record success atomically. A late payment cannot reopen a cancelled order. Real refunds are out of scope.

Error envelope:
```json
{"code":"OFFER_EXPIRED","message":"The offer has expired.","timestamp":"2026-12-22T10:30:00Z","request_id":"req-123e4567","details":{}}
```
Canonical fields: `code`, `message`, `timestamp`, `request_id`, and `details` (optional map/object for validation field errors or context; omitted or `{}` when empty). Use this consistent envelope for validation, auth, not found, invalid transition, idempotency conflict and other failures. 400 invalid input, 401 invalid credentials, 403 unauthorized role/owner, 404 missing resource, 409 illegal state/conflict. DTOs above are our chosen contract; the company did not define all bodies. Ignore unknown JSON fields on request deserialization for forward compatibility with extra evaluator fields.

## 5. Complete business flow
```mermaid
sequenceDiagram
 participant C as Customer
 participant A as API
 participant M as MySQL
 participant P as Mock payment
 participant R as Restaurant
 participant K as Kafka
 participant W as Dispatch worker
 participant G as Redis GEO
 participant D as Rider
 C->>A: Create order + idempotency key
 A->>M: Atomically insert PLACED + pending payment
 A-->>C: Order ID and total
 P->>A: Signed payment succeeded
 A->>M: Verify and persist payment
 R->>A: ACCEPTED
 A->>M: Check payment and state
 R->>A: READY
 A->>M: READY + WAITING + outbox event
 A-->>R: Response (no dispatch in HTTP)
 M-->>K: Outbox relay publishes order.ready
 K->>W: Consume
 W->>G: Nearest online eligible candidates
 W->>M: Reserve slot + pending offer
 D->>A: List and accept offer in 30 sec
 A->>M: Atomic assignment
 D->>A: PICKED_UP
 D->>A: Location pings every 5 sec
 A->>G: Update location and last seen
 A-->>C: SSE status, location and ETA
 D->>A: DELIVERED
 A->>M: Complete assignment + free capacity + outbox
 M-->>K: capacity.available event via relay
 K->>W: Wake oldest eligible waiting order
```

Order state: PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED. Customer can cancel PLACED; owning restaurant or admin may cancel before pickup. Cancelled and delivered are terminal. Restaurant controls ACCEPTED/READY; assigned rider controls pickup/delivery. Dispatch state is separate: NOT_READY, WAITING, OFFERED, ASSIGNED, CLOSED. Payment succeeds before restaurant acceptance. Capacity is assigned from offer acceptance until delivery/cancellation/revocation.

## 6. Dispatch correctness
1. READY transaction writes order, WAITING state and outbox.
2. Outbox relay polls 250 ms, claims with lease, publishes to Kafka, marks after acknowledgement. At-least-once events; consuming duplicate must be safe.
3. Candidate lookup: Redis GEO around restaurant within configurable 2 km, nearest first; filter riders whose last ping is at least 60 seconds old. Capacity hints advisory. Try additional candidates if stale hints or contention.
4. Offer transaction: lock order; ensure READY/WAITING, no pending offer or active assignment; lock rider; atomically reserve slot; create PENDING offer expiring after 30 s and set OFFERED.
5. Acceptance: lock order, offer, rider, then assignment where applicable. Check identity, current state, database current time < expiry, reserved slot; convert reservation to occupancy, insert unique active assignment, mark offer accepted. Commit before success response.
6. Expiry: recheck under same locks; if due and pending, release reservation once, return to WAITING, emit retry; next nearest rider not recently timed out. Persist retry due time on order. No blocked/sleeping worker.
7. When capacity opens, wake the oldest geographically eligible waiting orders immediately (periodic retry fallback). Never exceed capacity.
8. Offline pending offer: cancel safely and redispatch. Before pickup revoke active assignment under order lock and redispatch; after pickup flag operations rather than sending a second rider. Presence is a Redis snapshot; recheck before revocation and reconcile as pings resume.

Invariant: reserved + occupied <= capacity, both >=0. Enforce CHECK, generated unique pending_order_id and active_order_id. MySQL row locks + READ COMMITTED are required; retry transient deadlock/lock timeout in a fresh transaction with jitter (3 attempts). No network calls while holding SQL locks. Redis never makes final assignment decision.

At 100 riders × 2 = 200 simultaneous slots, 300 ready orders can require 100 waiting until deliveries or expirations free capacity. Do not fake throughput by overassigning.

## 7. Location, live tracking and ETA
Redis keys: riders:geo, riders:last_seen, rider:{id}:availability, optional tracking:order:{id}, tracking:events. Latest GPS stored once per rider, not a row per ping. Update coordinates and heartbeat atomically; timestamps are server receive milliseconds. Use stale-safe removal and query-time presence check. 100 riders = 20 pings/s on average; 10,000 = 2,000/s. SQL is used for sparse critical order transactions, not five-second GPS writes.

TrackingService generates one authorized snapshot/event model shared by SSE and WebSocket. Find rider's active assignments with indexed lookup (or cache with invalidation). ETA estimated with Haversine km × configurable road-distance factor ÷ average speed × 3600, with known wait if available. Before pickup use rider→restaurant→customer, after pickup rider→customer. Unassigned/stale location yields null rather than invented ETA. No traffic claims without evidence.

SSE GET /api/orders/:id/track: bearer token, ownership check, initial snapshot; then location/status/assignment updates. Sample event data:
```json
{"type":"LOCATION_UPDATE","order_id":1001,"status":"PICKED_UP","rider_location":{"lat":30.7046,"lng":76.7179},"eta_seconds":420,"timestamp":"2026-12-22T10:30:00Z"}
```
Heartbeat every 15 s, 30-minute connection timeout, bounded buffers, disconnect cleanup, reconnect with fresh snapshot, terminal event on delivery/cancellation. Disable proxy buffering and document client connection. Multi-instance fanout uses shared Redis Pub/Sub or broker; correctness comes from fresh snapshots, not Pub/Sub durability.

## 8. Optional hybrid WebSocket + chat
Implement after core and scored bonus features. Keep REST location and offer acceptance unchanged and retain SSE. STOMP over /ws, authenticate CONNECT with JWT; use private user destinations and enforce authorization for each subscription and send. Example:
- /user/queue/orders/{orderId}/tracking: private tracking events after authorized subscribe.
- /user/queue/offers: own offers published after commit.
- /app/orders/{orderId}/chat: send {"message":"Please use the back gate."}; never trust sender/receiver from client.
- /user/queue/orders/{orderId}/chat: private delivered chat event.

Customer and currently assigned rider may send only while active. Resolve assignment and recipient from authoritative DB; persist chat then deliver to both users after commit. Revoke obsolete access on reassignment/terminal state; check recipient eligibility at fanout. Reconnect may retrieve authorized paginated history (optional GET /api/orders/:id/chat). Use optional chat_messages migration in schema; mark read_at when authorized recipient acknowledges. Store message IDs for history and dedup, enforce size/rate and avoid exposing unrelated location or chat. Single instance simple broker is sufficient initially; for horizontal scale use shared event fanout and appropriate broker routing, not isolated in-memory destinations. Chat is a portfolio extension, not an explicitly scored bonus.

## 9. AI and operations
AI tools: getOrderStatus(orderId), getTrackingSnapshot(orderId), getDelayReason(orderId). Each tool enforces authenticated order ownership. Model must use actual tool results for status, location, ETA and delay; deterministic fallback on provider failure. Shared classifier with admin GET /api/ops/delays returns order ID, status, reason, evidence and observed time. Reasons: PAYMENT_PENDING, RESTAURANT_DELAY, NO_RIDER_AVAILABLE, OFFER_TIMEOUT, RIDER_OFFLINE, DELIVERY_DELAY, UNKNOWN. Use configurable evidence thresholds, never infer traffic without data.

## 10. Database and engineering summary
Nine core tables: users, restaurants, riders, orders, payments, payment_events, offers, assignments, outbox_events. Shared primary keys for restaurant/rider profiles. Unique customer/idempotency key on orders; payment state in payments; durable waiting state on orders; generated unique pending offer and active assignment; optional chat_messages table. See schema for SQL and mapping.

Configuration: location ping 5 s, offline 60 s, offer expiry 30 s (company); radius 2 km, outbox 250 ms, webhook ±300 s, SSE 15 s/30 min, 3 transaction attempts (our defaults). Use env-based JWT, payment, AI keys, evaluation flag. Public repo after brief unlock; no secrets committed. Expose health and /docs, include README API/track contracts, deployment steps and test results.

Verify all race tests in roadmap using real MySQL/Redis/Kafka; run simulator 200 orders/100 riders and evaluator scenario 300 orders in 120 s; report measured latency, queue lag, capacity, assignment correctness and SSE update delay. Prioritize all 100 mandatory points before bonuses (rate limiting, route batching, surge). No SQL execution or benchmarks were performed for these documentation files.
