# Tomato Backend — Database Schema & LLD

Target: MySQL 8.0.16+ (InnoDB), Redis GEO, Spring Boot, Kafka. All timestamps are UTC; configure database connections accordingly. This is the proposed implementation schema, not a company-supplied schema. Use Flyway migrations, and Hibernate `ddl-auto=validate`.

## 1. Tables and relationships

| Table | Purpose |
|---|---|
| users | JWT identity and roles |
| restaurants | Restaurant profile and pickup coordinates |
| riders | Authoritative capacity counters |
| orders | Order lifecycle and creation idempotency |
| payments | One mock payment per order |
| payment_events | Webhook deduplication |
| offers | Dispatch attempts and reservations |
| assignments | Confirmed assignment history |
| outbox_events | Durable asynchronous events |

Restaurant and rider profiles share their primary key with users. Customers and admins need no separate profile. Each restaurant and customer can have many orders; each order has one payment and many historical offers and assignments, but at most one pending offer and one active assignment. Each rider can have multiple offers and assignments within capacity.

```mermaid
erDiagram
 USERS ||--o| RESTAURANTS : profile
 USERS ||--o| RIDERS : profile
 USERS ||--o{ ORDERS : places
 RESTAURANTS ||--o{ ORDERS : prepares
 ORDERS ||--|| PAYMENTS : has
 PAYMENTS ||--o{ PAYMENT_EVENTS : receives
 ORDERS ||--o{ OFFERS : offered
 RIDERS ||--o{ OFFERS : receives
 ORDERS ||--o{ ASSIGNMENTS : assigned
 RIDERS ||--o{ ASSIGNMENTS : carries
 OFFERS ||--o| ASSIGNMENTS : accepted_as
```
Outbox events reference aggregates logically, without foreign keys.

## 2. SQL migration (V1__initial_schema.sql)

Execute in an empty MySQL database. IDs are signed BIGINT, mapped to Java Long. Monetary amounts use BigDecimal. Use VARCHAR-backed Java enums (`EnumType.STRING`). Generated columns are read-only in JPA.

```sql
CREATE TABLE users (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 name VARCHAR(100) NOT NULL,
 email VARCHAR(255) NOT NULL UNIQUE,
 password_hash VARCHAR(255) NOT NULL,
 role VARCHAR(20) NOT NULL,
 is_active BOOLEAN NOT NULL DEFAULT TRUE,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 CHECK (role IN ('CUSTOMER','RESTAURANT','RIDER','ADMIN'))
) ENGINE=InnoDB;

CREATE TABLE restaurants (
 id BIGINT PRIMARY KEY,
 name VARCHAR(150) NOT NULL,
 latitude DECIMAL(9,6) NOT NULL,
 longitude DECIMAL(9,6) NOT NULL,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 FOREIGN KEY (id) REFERENCES users(id),
 CHECK (latitude BETWEEN -85.051128 AND 85.051128),
 CHECK (longitude BETWEEN -180 AND 180)
) ENGINE=InnoDB;

CREATE TABLE riders (
 id BIGINT PRIMARY KEY,
 capacity INT NOT NULL DEFAULT 2,
 occupied_capacity INT NOT NULL DEFAULT 0,
 reserved_capacity INT NOT NULL DEFAULT 0,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 FOREIGN KEY (id) REFERENCES users(id),
 CHECK (capacity > 0 AND occupied_capacity >= 0 AND reserved_capacity >= 0
        AND occupied_capacity + reserved_capacity <= capacity)
) ENGINE=InnoDB;

CREATE TABLE orders (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 customer_id BIGINT NOT NULL,
 restaurant_id BIGINT NOT NULL,
 total DECIMAL(12,2) NOT NULL,
 status VARCHAR(20) NOT NULL DEFAULT 'PLACED',
 delivery_latitude DECIMAL(9,6) NOT NULL,
 delivery_longitude DECIMAL(9,6) NOT NULL,
 pickup_latitude DECIMAL(9,6) NOT NULL,
 pickup_longitude DECIMAL(9,6) NOT NULL,
 idempotency_key VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
 request_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 dispatch_state VARCHAR(20) NOT NULL DEFAULT 'NOT_READY',
 next_dispatch_at DATETIME(6) NULL,
 accepted_at DATETIME(6) NULL,
 ready_at DATETIME(6) NULL,
 picked_up_at DATETIME(6) NULL,
 delivered_at DATETIME(6) NULL,
 cancelled_at DATETIME(6) NULL,
 cancellation_reason VARCHAR(255) NULL,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 FOREIGN KEY (customer_id) REFERENCES users(id),
 FOREIGN KEY (restaurant_id) REFERENCES restaurants(id),
 UNIQUE KEY uk_order_idempotency (customer_id,idempotency_key),
 INDEX ix_customer_orders (customer_id,created_at),
 INDEX ix_restaurant_orders (restaurant_id,status,created_at),
 INDEX ix_dispatch_waiting (dispatch_state,status,next_dispatch_at,ready_at,id),
 INDEX ix_ready_fifo (dispatch_state,status,ready_at,id),
 CHECK (total > 0),
 CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
 CHECK (dispatch_state IN ('NOT_READY','WAITING','OFFERED','ASSIGNED','CLOSED')),
 CHECK (delivery_latitude BETWEEN -85.051128 AND 85.051128),
 CHECK (delivery_longitude BETWEEN -180 AND 180),
 CHECK (pickup_latitude BETWEEN -85.051128 AND 85.051128),
 CHECK (pickup_longitude BETWEEN -180 AND 180)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE payments (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 order_id BIGINT NOT NULL UNIQUE,
 amount DECIMAL(12,2) NOT NULL,
 status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
 paid_at DATETIME(6) NULL,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 FOREIGN KEY (order_id) REFERENCES orders(id),
 CHECK (amount > 0),
 CHECK (status IN ('PENDING','SUCCEEDED'))
) ENGINE=InnoDB;

CREATE TABLE payment_events (
 event_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY,
 payment_id BIGINT NOT NULL,
 event_type VARCHAR(80) NOT NULL,
 payload_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 signature_timestamp BIGINT NOT NULL,
 processed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 FOREIGN KEY (payment_id) REFERENCES payments(id),
 INDEX ix_payment_events_payment (payment_id)
) ENGINE=InnoDB;

CREATE TABLE offers (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 order_id BIGINT NOT NULL,
 rider_id BIGINT NOT NULL,
 status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 expires_at DATETIME(6) NOT NULL,
 resolved_at DATETIME(6) NULL,
 resolution_reason VARCHAR(100) NULL,
 pending_order_id BIGINT GENERATED ALWAYS AS
   (CASE WHEN status='PENDING' THEN order_id ELSE NULL END) STORED,
 FOREIGN KEY (order_id) REFERENCES orders(id),
 FOREIGN KEY (rider_id) REFERENCES riders(id),
 UNIQUE KEY uk_pending_order (pending_order_id),
 INDEX ix_offer_expiry (status,expires_at,id),
 INDEX ix_rider_offers (rider_id,status,expires_at),
 INDEX ix_order_attempts (order_id,rider_id,created_at),
 CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','CANCELLED')),
 CHECK (expires_at > created_at)
) ENGINE=InnoDB;

CREATE TABLE assignments (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 order_id BIGINT NOT NULL,
 rider_id BIGINT NOT NULL,
 offer_id BIGINT NOT NULL UNIQUE,
 status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
 assigned_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 ended_at DATETIME(6) NULL,
 end_reason VARCHAR(100) NULL,
 active_order_id BIGINT GENERATED ALWAYS AS
   (CASE WHEN status='ACTIVE' THEN order_id ELSE NULL END) STORED,
 FOREIGN KEY (order_id) REFERENCES orders(id),
 FOREIGN KEY (rider_id) REFERENCES riders(id),
 FOREIGN KEY (offer_id) REFERENCES offers(id),
 UNIQUE KEY uk_active_order (active_order_id),
 INDEX ix_rider_assignments (rider_id,status),
 INDEX ix_order_assignments (order_id,assigned_at),
 CHECK (status IN ('ACTIVE','COMPLETED','REVOKED'))
) ENGINE=InnoDB;

CREATE TABLE outbox_events (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
 aggregate_type VARCHAR(40) NOT NULL,
 aggregate_id BIGINT NOT NULL,
 event_type VARCHAR(80) NOT NULL,
 payload JSON NOT NULL,
 status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
 attempts INT NOT NULL DEFAULT 0,
 available_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 claim_token CHAR(36) NULL,
 lease_until DATETIME(6) NULL,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 published_at DATETIME(6) NULL,
 last_error VARCHAR(500) NULL,
 INDEX ix_outbox_poll (status,available_at,id),
 INDEX ix_outbox_lease (status,lease_until),
 CHECK (status IN ('PENDING','PROCESSING','PUBLISHED')),
 CHECK (attempts >= 0)
) ENGINE=InnoDB;
```

## 3. Business rules and field rationale

- `users`: BCrypt password hashes; normalized email; public registration only CUSTOMER. Seed admin from environment; eval actors create matching profiles and JWTs. Enforce role/profile consistency in service transactions. Use `@MapsId` for shared IDs.
- `orders`: pickup coordinates snapshot restaurant location at creation. Customer identity comes from JWT. Simplified total supplied by caller (assignment scope, not production pricing). Store canonical request SHA-256; same customer/key and same payload returns original order, changed payload returns 409. Insert directly under unique constraint; on conflict roll back and fetch in a fresh transaction. Create payment in same transaction.
- `payments`: verify raw-body HMAC and timestamp (proposed ±300 seconds), then lock order/payment, validate amount and event type. Insert event ID and mark payment succeeded atomically. Duplicate event returns 409 without side effects. A new event for already-paid order must not charge or mutate payment again. Do not allow restaurant acceptance before success. Late payment after cancellation must not reopen order; refund processing is outside mock scope and should be flagged for ops.
- `offers`: PENDING consumes one reserved slot; expiry is 30 seconds. Unique generated column allows multiple historical offers but only one pending offer per order (MySQL allows multiple NULLs in unique indexes).
- `assignments`: ACTIVE consumes one occupied slot, including before pickup. COMPLETED or REVOKED releases it. Validate offer/order/rider correspondence in service. Generated unique column prevents two active assignments. Do not delete history.
- `outbox_events`: write in the same transaction as business state changes. Poll every 250 ms, claim batches with FOR UPDATE SKIP LOCKED and a lease, commit before publishing to Kafka; mark published only after broker acknowledgement and only for matching claim token. Recover expired leases. Delivery is at least once; consumers revalidate state and handle duplicates. Retry with bounded backoff and alert on persistent failures.

## 4. State machines

Order: PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED. Proposed cancellation: customer may cancel PLACED; restaurant/admin may cancel PLACED, ACCEPTED or READY before pickup. Terminal states cannot change. Only owning restaurant accepts/marks ready; only actively assigned rider picks up/delivers. Dispatch state is separate: NOT_READY → WAITING → OFFERED → ASSIGNED → CLOSED. Expiry returns OFFERED to WAITING; pre-pickup revocation returns ASSIGNED to WAITING. Cancellation closes dispatch and releases any reservation/assignment atomically.

Offer: PENDING → ACCEPTED / EXPIRED / CANCELLED. Assignment: ACTIVE → COMPLETED / REVOKED. Payment: PENDING → SUCCEEDED.

## 5. Critical transaction rules

Use READ COMMITTED and explicit row locks for dispatch. Consistent lock order: order → offer (if any) → rider → assignment (if any); payment paths lock order before payment. All writers follow the same order. Never hold a DB lock during Redis/Kafka/AI/network calls. Retry whole deadlocked transaction in a fresh transaction up to 3 attempts with jitter. Redis candidate selection happens before transaction; revalidate authoritative business state inside. Presence is a recent Redis snapshot, not a transactional MySQL guarantee; offline recovery handles subsequent changes.

| Operation | Atomic changes |
|---|---|
| Mark READY | Order READY/WAITING + ready timestamp + outbox order.ready |
| Create offer | Lock order, ensure READY/WAITING and no active assignment/pending offer; lock rider, reserve one slot; insert offer; set OFFERED |
| Accept | Lock order/offer/rider; verify owner, PENDING, READY/OFFERED, current time strictly before expiry, reservation; convert reserved to occupied; insert ACTIVE assignment; mark offer ACCEPTED; set ASSIGNED; outbox event |
| Expire | Lock same rows; if still PENDING and time >= expiry, mark EXPIRED, decrement reservation, set WAITING, emit retry event |
| Pickup | Lock order and active assignment via consistent order; verify assigned rider; set PICKED_UP |
| Deliver | Lock order/rider/assignment; verify PICKED_UP and active rider; mark DELIVERED/COMPLETED/CLOSED; decrement occupied; outbox capacity.available |
| Offline before pickup | Recheck presence, lock order/rider/assignment; if still READY and ACTIVE, revoke assignment, release capacity, set WAITING; emit redispatch |
| Cancel | Lock order and related offer/rider/assignment; validate policy; release exactly one applicable reservation or occupied slot; close order and emit events |

Example atomic reservation:
```sql
UPDATE riders SET reserved_capacity=reserved_capacity+1
WHERE id=? AND occupied_capacity+reserved_capacity<capacity;
```
Require affected rows = 1; otherwise roll back and try next candidate. Check current time after lock acquisition (not transaction start). Late accept returns 409; repeated successful accept can return existing assignment without incrementing counters. Expiry and accept contend on the same order lock. No pending offer may coexist with an active assignment: enforced by locked order checks across both tables. Capacity counters must equal counts of PENDING offers and ACTIVE assignments; periodically audit and alert on discrepancies.

## 6. Dispatch retry and indexing

- Redis GEO returns nearest candidates in configurable 2 km radius, sorted ascending; filter stale riders and cached capacity. MySQL makes final capacity decision. Cache misses or stale negatives must not permanently exclude eligible riders; refresh from DB and retry.
- After expiry, try next eligible rider, excluding recently attempted riders using persisted offer history (see note below); after exhausting candidates, schedule a new round with bounded backoff. Keep order READY/WAITING and persist next_dispatch_at.
- On delivery, expiry, cancellation or rider coming online, trigger immediate retry of oldest geographically eligible waiting orders (ready_at,id). Do not wait for long backoff. Scheduled fallback scans due orders. Parallel workers recheck state under order lock.
- 100 riders × capacity 2 = 200 simultaneous slots; 300 orders may require waiting. Never exceed capacity to satisfy throughput.
- `ix_offer_expiry` supports expiration sweeps; `ix_rider_assignments` supports tracking and offline recovery; `ix_ready_fifo` supports oldest-first wakeups; `ix_dispatch_waiting` supports scheduled due retries. Verify actual plans using EXPLAIN.

**Retry-round implementation:** use the existing offer history and last-attempt timestamps for bounded exclusion, e.g. exclude riders with an expired/cancelled attempt in the last 60 seconds; if no eligible candidate remains, schedule a retry after the exclusion window (or wake earlier for another eligible rider). No separate job table is needed. The 60-second exclusion is a proposed default.

## 7. Redis schema (not MySQL tables)

| Key | Type | Content |
|---|---|---|
| riders:geo | GEO sorted set | rider ID → longitude, latitude |
| riders:last_seen | Sorted set | rider ID → server timestamp in milliseconds |
| rider:{id}:availability | Hash | capacity, occupied, reserved (cache only) |
| tracking:order:{id} | Hash or JSON string | optional latest tracking snapshot, short TTL |
| tracking:events | Pub/Sub channel | optional cross-instance SSE fanout |

Every 5 seconds update GEO and last_seen together using Lua or MULTI/EXEC. Redis GEO longitude comes first. Use server receive time and avoid older concurrent updates overwriting newer ones. Offline if last seen is at least 60 seconds old; sweep stale entries and remove GEO membership atomically only if timestamp still stale. GEO members do not have individual TTLs. Refresh availability after committed capacity changes; cache is advisory. On Redis restart rebuild capacity from MySQL; fresh pings rebuild locations. Never assume missing location means online. If Redis is unavailable, keep orders waiting rather than dispatch blindly. Do not persist every ping to MySQL.

## 8. Tracking and operations

SSE uses authenticated order ownership; initial snapshot from DB and Redis, then status/location updates, 15-second heartbeats, explicit 30-minute timeout and reconnect. Location events can use Redis Pub/Sub; reconnect obtains latest snapshot. ETA uses Haversine distance, configurable speed and road-distance multiplier; before pickup include rider→restaurant→customer; after pickup use rider→customer. Mark estimates unavailable for stale/missing location. No fabricated traffic claims.

Admin GET /api/ops/delays and AI tools share a delay classification service. Derive reasons from order timestamps, payment, offer history, assignment and Redis presence: PAYMENT_PENDING, RESTAURANT_DELAY, NO_RIDER_AVAILABLE, OFFER_TIMEOUT, RIDER_OFFLINE, DELIVERY_DELAY, UNKNOWN. Use configurable thresholds; do not claim delay without evidence. No separate AI or delay table needed initially.

## 9. Build order and verification

- [ ] Flyway migration; validate all constraints against real MySQL (not H2).
- [ ] Users, restaurants, riders; auth and eval actors.
- [ ] Orders and payments; concurrent duplicate creation and signed webhook tests.
- [ ] Redis location ingestion and offline detection.
- [ ] Outbox publisher and Kafka consumer.
- [ ] Offers, assignments, expiry and waiting-order retries.
- [ ] SSE tracking and ETA; AI tools and admin delay endpoint.
- [ ] Race tests: same order offered concurrently; same rider last slot; simultaneous accept/expiry; duplicate accept; pickup vs revocation; cancellation vs accept; repeated delivery; duplicate Kafka events; outbox crash recovery.
- [ ] Simulator: 200 orders/100 moving riders and evaluation-style 300 orders/100 riders in 2 minutes; verify zero duplicate active assignments and no capacity violations.
- [ ] Deploy with eval flag enabled and specified webhook secret in environment, public repo, /docs, exact evaluation contracts.

## 10. Optional WebSocket/chat extension (after mandatory features)

SSE remains the core tracking endpoint. WebSocket uses the same TrackingService and live events; no additional table is needed for WebSocket tracking or rider offer notification. Only persistent chat needs a new table.

```sql
-- V2__chat_messages.sql (optional)
CREATE TABLE chat_messages (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 order_id BIGINT NOT NULL,
 assignment_id BIGINT NOT NULL,
 sender_id BIGINT NOT NULL,
 receiver_id BIGINT NOT NULL,
 message VARCHAR(1000) NOT NULL,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 read_at DATETIME(6) NULL,
 FOREIGN KEY (order_id) REFERENCES orders(id),
 FOREIGN KEY (assignment_id) REFERENCES assignments(id),
 FOREIGN KEY (sender_id) REFERENCES users(id),
 FOREIGN KEY (receiver_id) REFERENCES users(id),
 INDEX ix_chat_assignment (assignment_id,id),
 INDEX ix_chat_receiver (receiver_id,read_at,id),
 CHECK (sender_id <> receiver_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

Derive sender from JWT, receiver from active assignment and customer identity. Lock order before checking current assignment and persisting a message; serialize against reassignment/completion. Notify only the two authorized participants after commit. For reliable recovery after disconnect, read paginated history scoped to the participant and assignment. No new messages after assignment revocation or order completion; remove subscriptions or use private user destinations with per-message authorization. Keep historical messages isolated across assignment changes. Limit message length and rate; do not log message contents.

## 11. Scope and limitations

No menu, cart, item, location history or refund ledger tables are required. Chat history is only needed for the optional extension. Nine core tables are sufficient: idempotency lives on orders, payment state lives on payments, durable waiting state lives on orders, and assignment history is authoritative; no duplicate columns or separate dispatch job/idempotency tables are needed. Route batching and surge are optional later. This schema is a design artifact; SQL has not been executed against a live MySQL server and performance has not been benchmarked. Validate migrations and integration tests before deployment. API paths and exact evaluation hooks remain as defined by the company; unspecified schemas and policies follow our roadmap.
