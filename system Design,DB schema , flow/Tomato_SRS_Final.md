# Tomato — Software Requirements Specification
Version 2.0 — consolidated design baseline | Company backend assignment | Requirements baseline

## 1. Purpose and scope
Build a food-delivery backend supporting 50,000 orders per day in one city. Assign nearby eligible riders asynchronously, enforce assignment and capacity invariants, and provide live tracking, payments and grounded AI support. Frontend optional; API is the evaluation surface. A modular single deployable is acceptable.

## 2. Actors
- Customer: create and view own orders, track delivery, ask support questions.
- Restaurant: manage authorized orders and mark food ready after payment and acceptance.
- Rider: publish location, view and accept own offers, update authorized delivery status.
- Admin: authorized operational oversight.
- Payment provider: send signed payment events.
- Dispatch worker: select riders, issue offers, expire and retry offers asynchronously.

## 3. Functional requirements (mandatory)
| ID | Requirement | Acceptance criteria |
|---|---|---|
| FR-01 / M1 | JWT authentication, four roles, resource-level authorization, validation and consistent errors. | Invalid credentials, unauthorized access and invalid input rejected. |
| FR-02 / M2 | Idempotent order creation using Idempotency-Key. | Concurrent retries do not create duplicate orders. Order JSON contains id, status, total. |
| FR-03 / M2 | Enforce PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED and cancellation rules. | Illegal transitions rejected; restaurant acceptance requires successful payment. |
| FR-04 / M3 | Ingest rider coordinates every 5 seconds using efficient geospatial storage. | Nearby riders queryable; riders silent for 60 seconds excluded from dispatch. |
| FR-05 / M4 | READY triggers queue-driven dispatch outside HTTP request. | Nearest eligible rider within configured radius receives offer. |
| FR-06 / M4 | Offers expire after 30 seconds; retry next eligible rider. | Late acceptance cannot create assignment; no eligible rider handled safely. |
| FR-07 / M4 | Atomic assignment and capacity enforcement. | At most one assigned rider per order; active load never exceeds rider capacity under parallel requests. |
| FR-08 / M5 | Authorized live order tracking via SSE or documented WebSocket. | Location, status and updating sensible ETA reach customer. |
| FR-09 / M6 | Verify signed payment webhook and process idempotently. | Forged or stale requests rejected; duplicate events have no repeated effects; unpaid order cannot be accepted. |
| FR-10 / M7 | AI support uses tools to retrieve actual order data and classify delay reasons for ops. | Answers where order is and why late without fabricated status; access limited to authorized orders. |
| FR-11 | OpenAPI documentation at /docs. | Evaluators can inspect API contracts. |
| FR-12 | Environment-gated evaluation actor creation and rider offer listing. | Exact paths and response keys below preserved. |

## 4. Required API contract
| Method | Path | Purpose |
|---|---|---|
| POST | /api/orders | Create order; Idempotency-Key header |
| POST | /api/orders/:id/status | Change status |
| POST | /api/riders/:id/location | Rider location ping |
| POST | /api/riders/:id/offers/:offerId/accept | Accept offer |
| GET | /api/orders/:id | Read order (id, status, total) |
| GET | /api/orders/:id/track | SSE tracking (selected for evaluation compatibility) |
| POST | /api/eval/actors | Evaluation actor setup; env flag |
| GET | /api/riders/:id/offers | List offers |
| POST | /api/payments/webhook | Signed payment callback |
| POST | /api/support/ask | Grounded AI support |
| GET | /docs | OpenAPI docs |
| POST | /api/auth/register | Customer registration (selected addition) |
| POST | /api/auth/login | JWT login (selected addition) |
| GET | /api/ops/delays | Admin delay classification (selected addition) |

### Exact automated test hooks
`POST /api/eval/actors` request:
```json
{"riders": n, "restaurants": n, "customers": n, "near": {"lat": 0, "lng": 0}, "rider_capacity": 2}
```
Here n denotes an integer count; coordinates above are illustrative.
Response shape:
```json
{"riders": [{"id": "...", "token": "...", "capacity": 2}], "restaurants": [{"id": "...", "token": "..."}], "customers": [{"id": "...", "token": "..."}]}
```
`GET /api/riders/:id/offers` response:
```json
{"offers": [{"offer_id": "...", "order_id": "..."}]}
```
`POST /api/payments/webhook` body:
```json
{"id": "...", "type": "payment.succeeded", "data": {"order_id": "...", "amount": 100}}
```
Header: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`.
Deployment evaluation secret: `whsec_aiopen_r2_test`. Configure through environment, not hardcoded in source. Verify raw body before parsing; use constant-time comparison and timestamp freshness validation.

## 5. Non-functional requirements
| ID | Quality attribute | Requirement / proposed target |
|---|---|---|
| NFR-01 | Scalability | 50,000 orders/day; test 100 riders and 300 orders in 2 minutes. |
| NFR-02 | Latency | Initial eligible rider offer within seconds; proposed p95 ≤ 2 seconds under evaluation load, excluding rider response time. |
| NFR-03 | Consistency | Zero double assignment and zero capacity violations; database-enforced transactional invariants. |
| NFR-04 | Security | JWT, role and ownership checks, input validation, webhook authentication, secret management, TLS in deployment. |
| NFR-05 | Reliability | Proposed durable queue/outbox, idempotent consumers, recoverable offer expiration and bounded retries. |
| NFR-06 | Freshness | Pings every 5 seconds; offline at 60 seconds; proposed tracking update within 2 seconds of ingestion under test load. |
| NFR-07 | Maintainability | Clear modules, documented APIs, configuration and reproducible deployment. |
| NFR-08 | Observability | Proposed structured logs, queue lag, dispatch latency, expired offers, active riders and assignment failures. |
| NFR-09 | Privacy | Proposed restrict location and order data to authorized actors; avoid sensitive logs. |
| NFR-10 | AI reliability | Ground responses in retrieved data; report unknown causes rather than inventing them. |

## 6. Good-to-have and bonus
- G1: integration tests for dispatch races, concurrent accepts and capacity enforcement.
- G2: simulator for 200 orders and 100 moving riders.
- Bonus: route-compatible batching of two orders, surge-aware assignment, rate limiting.

## 7. Evaluation and delivery
| Area | Points |
|---|---:|
| API design and auth | 10 |
| State machine and idempotency | 15 |
| Location store | 10 |
| Dispatch concurrency | 20 |
| Realtime tracking and ETA | 15 |
| Payment webhook | 10 |
| AI support | 10 |
| Engineering | 10 |
| Bonus | +30 |

Public GitHub repository created after brief unlock; deployed API with evaluation flag and required webhook secret; README with setup, API usage, tracking protocol and design decisions. Walkthrough must explain double assignment prevention, late acceptance and scaling location writes.


## 8. Final design scope and assumptions
- The supplied brief is complete. No further company clarifications are needed. Undocumented evaluator payload expectations remain a risk; use the selected contracts in Tomato_System_Design.md.
- Core: SSE tracking, JWT role and ownership checks, signed payment processing, Redis GEO, Kafka dispatch, MySQL transactional assignments and a shared delay classifier for AI and admin ops.
- Register customers publicly; securely provision riders/restaurants and seed admin through environment configuration. Evaluation hook is enabled only for the evaluation deployment.
- Use simplified total-only ordering; validate a positive decimal total and store it immutably; signed payment amount must match. This is a mock pricing assumption, not production pricing security.
- Optional portfolio extension after core: WebSocket + STOMP for tracking, private offers and rider/customer chat. Chat is not an explicitly scored bonus; do not prioritize it over mandatory requirements. Persistent chat has a separate optional migration.
- Bonus features per brief: route-aware batching, surge-aware assignment, rate limiting.
- Design defaults: 2 km initial dispatch radius, 250 ms outbox polling, 15 s SSE heartbeat, 30 min SSE timeout, 300 s webhook tolerance, three transaction attempts. These are configurable engineering choices, not company requirements.
- SQL and latency targets are not yet validated by execution or load tests. See the companion schema and roadmap.
