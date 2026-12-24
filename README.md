# Tomato Live — order dispatch & live tracking backend

FastAPI · PostgreSQL · Redis (GEO, Streams, Pub/Sub, Lua) · SSE

**Live:** https://tomato-live-order-dispatch-and-live-tracking-production.up.railway.app ·
[API docs](https://tomato-live-order-dispatch-and-live-tracking-production.up.railway.app/docs) ·
[**Live tracking demo**](https://tomato-live-order-dispatch-and-live-tracking-production.up.railway.app/demo) (click *Start live demo*) ·
[metrics](https://tomato-live-order-dispatch-and-live-tracking-production.up.railway.app/metrics)

### Results on the live deployment

`sim/simulator.py` against the Railway deployment — 100 moving riders (capacity 2), 200 orders over 2 minutes,
10% of riders ignoring offers to exercise the 30s timeout:

| Metric | Result |
|---|---|
| Orders made READY | 200 |
| Double assignments | **0** |
| READY → rider assigned | p50 **1.6s**, p95 **3.8s** (includes client→Railway network round trips and 1s offer polling) |
| Rejections | 2 × `OFFER_RELEASED` (spare offers handed back when a rider filled up — expected) |

Locally (same simulator, no network hop): 200/200 assigned, 0 double assignments, p95 2.8s.
The simulator does not measure rider capacity; that limit is asserted against the database in `tests/test_dispatch.py`.

```mermaid
flowchart LR
  C[Customer] -->|POST /orders| API
  R[Restaurant] -->|status| API
  P[Payment provider] -->|signed webhook| API
  D[Rider app] -->|ping 5s / offers / accept| API
  API -->|READY event -> XADD| Q[(Redis Stream<br/>dispatch)]
  Q --> W[Dispatch workers]
  W -->|GEOSEARCH| G[(Redis GEO<br/>online riders)]
  W -->|offer row| PG[(Postgres)]
  API -->|atomic claim| PG
  API -->|PUBLISH order:id| PS[(Redis Pub/Sub)]
  PS --> SSE[SSE /orders/:id/track] --> C
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for the diagram, data model and trade-offs.

## Setup

**Docker (everything included):**
```bash
cp .env.example .env               # edit JWT_SECRET
docker compose up --build          # API on :8000, docs at http://localhost:8000/docs
```

**Without Docker** (needs Python 3.12+, Postgres 14+, Redis 6.2+):
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env               # point DATABASE_URL / REDIS_URL at your instances
uvicorn app.main:app --reload
```
Tables are created on startup.

**Tests and simulator:**
```bash
pytest -q                          # uses TEST_DATABASE_URL / TEST_REDIS_URL
python sim/simulator.py --base http://localhost:8000 --riders 100 --orders 200
```

**Environment** (`.env.example` lists all of them): `DATABASE_URL` (must use `postgresql+asyncpg://`), `REDIS_URL`,
`JWT_SECRET`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`, `ENABLE_EVAL=true`, optional `ANTHROPIC_API_KEY`.

## Test logins

There are no passwords. Every actor gets a JWT from the eval hook, which is enabled on the live deployment:

```bash
curl -s -X POST https://tomato-live-order-dispatch-and-live-tracking-production.up.railway.app/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders":2,"restaurants":1,"customers":1,"admins":1,"near":{"lat":12.97,"lng":77.59},"rider_capacity":2}'
```
Use each `token` as `Authorization: Bearer <token>`, or click **Authorize** in `/docs` and paste it there.
Roles: `customer`, `restaurant`, `rider`, `admin` (the `admins` count is optional and gives you an admin for `/api/ops/*`).

**Quick walkthrough:** create an order as the customer → send a signed `payment.succeeded` webhook → restaurant sets
`ACCEPTED` then `READY` → rider pings a location and polls `/offers` → accept → `PICKED_UP` → `DELIVERED`, with
`/api/orders/:id/track` open in another terminal (`curl -N ...?token=<customer token>`).

## Feature status

| ID | Feature | Status |
|---|---|---|
| M1 | JWT auth with 4 roles, validation, one error format | ✅ Done |
| M2 | State machine with cancellation rules, idempotent creation | ✅ Done |
| M3 | Redis GEO locations, 60s offline eviction | ✅ Done |
| M4 | Queue-driven dispatch, 30s offers, safe under parallel dispatch | ✅ Done (0 double assignments live) |
| M5 | SSE tracking with live location, status and ETA | ✅ Done |
| M6 | HMAC webhook, replay/forgery rejection, payment gates acceptance | ✅ Done |
| M7 | AI support via tool calls, delay classification for ops | ✅ Done (LLM optional, deterministic fallback) |
| G1 | Integration tests for dispatch races | ✅ Done (full suite: 44 tests) |
| G2 | Simulator: 200 orders, 100 moving riders | ✅ Done |
| Bonus | Batching 2 orders per rider | ✅ Done |
| Bonus | Surge-aware assignment | ✅ Done |
| Bonus | Rate limiting | ✅ Done |
| Extra | Rider decline endpoint (instant re-offer) | ✅ Done |
| Extra | Admin bootstrap + user management endpoints, `/auth/me`, token refresh | ✅ Done |
| Extra | Prometheus `/metrics` (HTTP latency histograms, dispatch counters, queue depth, online riders, surge) | ✅ Done |
| Extra | Live tracking map page `/demo` (optional frontend) | ✅ Done |
| — | Alembic migrations | ⬜ Not built (`create_all` on startup) |

## Module layout (ports & adapters)

| Layer | Path | Depends on |
|---|---|---|
| Domain (pure) | `app/domain/` — state machine, geo/ETA, event dispatcher | nothing |
| Ports | `app/ports/interfaces.py` — `LocationStore`, `EventBus`, `DispatchQueue`, `RateLimiter` | domain |
| Services | `app/services/` — orders, payments, dispatch, tracking, support | ports + DB models |
| Adapters | `app/adapters/redis_adapters.py` | redis |
| Workers | `app/workers/dispatcher.py` | services |
| API | `app/api/` — routes, schemas | services |
| Composition root | `app/container.py` | everything (only place that knows concrete classes) |

Modules never import each other for side effects: e.g. orders emits `order.status_changed`; the container wires that to
"enqueue dispatch" and "push SSE update". Swapping Redis GEO → PostGIS or Streams → SQS/Kafka is a new adapter only.
The worker runs in-process (`RUN_WORKERS=true`) or as a separate process: `python -m app.workers.dispatcher`.

## API

All errors: `{"error": {"code": "ILLEGAL_TRANSITION", "message": "...", "details": {...}}}`. Auth: `Authorization: Bearer <JWT>` (roles: customer, restaurant, rider, admin).

| Method | Path | Who |
|---|---|---|
| POST | `/api/orders` (header `Idempotency-Key`) | customer |
| GET | `/api/orders/:id` | owner customer / restaurant / assigned or offered rider / admin |
| POST | `/api/orders/:id/status` `{"status", "reason?"}` | per state machine |
| GET | `/api/orders/:id/events` | audit timeline |
| GET | `/api/orders/:id/track` | **SSE**, see below |
| POST | `/api/riders/:id/location` `{"lat","lng","ts?"}` | rider (self) |
| GET | `/api/riders/:id/offers` → `{"offers":[{"offer_id","order_id","expires_in",...}]}` | rider (self) |
| POST | `/api/riders/:id/offers/:offerId/accept` | rider (self) |
| POST | `/api/riders/:id/offers/:offerId/decline` `{"reason?"}` | rider (self) — re-offered to next rider immediately |
| POST | `/api/payments/webhook` | provider (HMAC) |
| POST | `/api/support/ask` `{"question","order_id?"}` | customer |
| GET | `/api/ops/delays`, `/api/ops/stats` | admin |
| POST | `/api/auth/admin-token` (header `X-Admin-Key`) | bootstrap an admin JWT when `ADMIN_API_KEY` is set |
| POST | `/api/admin/users` `{"role","name","location?","capacity?"}` | admin: create any actor, returns its JWT |
| GET / POST | `/api/auth/me`, `/api/auth/refresh` | any authenticated user |
| GET | `/metrics` | Prometheus exposition |
| GET | `/demo` | live tracking map (Leaflet + SSE) |
| POST | `/api/eval/demo` | test hook: runs one self-driving delivery for the demo page |
| POST | `/api/eval/actors` | test hook (`ENABLE_EVAL=true`); also accepts optional `admins: n`, `spread_km` |

Order create body: `{"restaurant_id", "items":[{"name","qty","price"}], "total?", "dropoff?":{"lat","lng"}}`.
`total` is computed from items if omitted, and `dropoff` defaults to the customer's location. The parser also accepts
common spellings, so clients aren't rejected over shape:
`restaurantId`; item `quantity`/`unit_price`/`item_id`; `amount` for total; `delivery_location`/`location`/top-level
`lat,lng`, with `latitude`/`longitude`. Items without prices are priced at 100 each, and an empty order gets one default
item, so an order always has a total for the payment webhook to match. Values are still strictly validated.

### Live tracking (SSE)

`GET /api/orders/:id/track` with `Authorization: Bearer` **or** `?token=` (browser `EventSource` can't set headers).

```
event: snapshot            <- immediately, current state
event: location            <- every rider ping while assigned
event: order.status_changed | order.rider_assigned | order.paid
data: {"order_id","status","rider_id","rider":{"lat","lng","ts","speed_kmh"},"eta_seconds","eta_at","at"}
```
Heartbeat comment every ~15s; stream closes after DELIVERED/CANCELLED.

**ETA:** before pickup `rider→restaurant→customer`, after pickup `rider→customer`; haversine × 1.3 road factor ÷ rider
speed (EWMA of pings while moving, starting from 20 km/h, floor 10 km/h; stops don't inflate it). Before a rider exists: prep buffer + ride time.

## State machine

```
PLACED ──(restaurant, requires PAID)──> ACCEPTED ──(restaurant)──> READY ──(assigned rider)──> PICKED_UP ──(rider)──> DELIVERED
CANCELLED: customer while PLACED · restaurant while PLACED/ACCEPTED · admin any time before DELIVERED
```
Defined as a data table in `app/domain/order_state.py`. Illegal → 409 `ILLEGAL_TRANSITION`, wrong role → 403.
Writes use `UPDATE ... WHERE status = <current>` so two concurrent transitions can't both win.
Delivered/cancelled orders release the rider's capacity.

**Idempotency:** `(customer_id, Idempotency-Key)` primary key stores a SHA-256 of the body. Same key + same body →
original order (201, `Idempotent-Replayed: true`); same key + different body → 422 `IDEMPOTENCY_KEY_MISMATCH`.
Concurrent duplicates race on the PK; the loser returns the winner's order.

## Dispatch (concurrency)

1. READY → order id is `XADD`ed to a Redis Stream (consumer group, at-least-once; crashed consumers' messages are
   reclaimed with `XAUTOCLAIM`). Never done inside the HTTP request.
2. Worker: `GEOSEARCH` online riders within radius, filter `load + pending_offers < capacity`, rank untried riders first,
   then distance (± batching bonus). Creates **one** offer (30s TTL). A partial unique index
   `offers(order_id) WHERE status='pending'` makes a second live offer impossible even with many workers.
3. Accept is one transaction of three guarded updates — any failure rolls back all:
   - `offers  SET accepted WHERE status='pending' AND expires_at > now`
   - `riders  SET load=load+1 WHERE load < capacity`
   - `orders  SET rider_id=... WHERE rider_id IS NULL AND status='READY'`
4. Sweeper (1s): expired offers → re-queue immediately to the next rider. Riders silent 60s are evicted from the GEO set
   atomically (Lua). A 10s safety net re-queues any READY order without a live offer (lost messages, restarts).
5. If parallel workers over-offer a rider, their spare offers are released the moment they hit capacity.

Correctness lives in the database, so any number of API replicas / workers is safe.

Verified: `tests/test_dispatch.py` (100 riders × cap 2, 300 orders, every offer accepted twice in parallel) and
`sim/simulator.py` against the live deployment — 0 double assignments (see results above).

## Payments

`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` verified on the **raw bytes** with constant-time
compare; `|now - t| > 300s` rejected (replay window). Event `id` is a primary key in `payment_events` → replays are
200 `{"duplicate": true}` with no effect. Amount must equal the order total. Payment flips `payment_status` to `PAID`;
the restaurant can only accept after that.

## AI support

`/api/support/ask` gathers facts through tools — `get_order`, `get_tracking`, `get_timeline`, `classify_delay` — all
scoped to the caller's orders. With `ANTHROPIC_API_KEY` set, the model phrases the answer via tool calls and must tag
the status it states; answers naming any status other than the DB's are discarded for the deterministic composer.
Without a key, the deterministic composer answers from the same tools. Response always includes the authoritative
`status` and the tool calls made.

Delay reasons (also at `/api/ops/delays` for ops): `payment_pending`, `restaurant_not_accepted`, `prep_overrun`,
`no_rider_available`, `rider_offline`, `rider_stalled`, `long_distance`, `on_track`.

## Observability

`GET /metrics` exposes Prometheus text: `http_requests_total` and `http_request_duration_seconds` (per route template
and status class), `dispatch_{processed,offered,no_rider,expired,evicted}_total`, `dispatch_queue_depth`,
`riders_online` and `dispatch_surge_factor`. `/api/ops/stats` and `/api/ops/delays` give the same picture as JSON for admins.

## Live tracking demo

Open `/demo` and click **Start live demo**. The server runs one full delivery through the real services:
a signed webhook, restaurant accept and ready, a dispatch offer, rider acceptance, a rider driving with 1 ping/s,
pickup and delivery. The page follows it over SSE: rider marker and trail, progress steps and a live ETA. To watch any
order, open `/demo?order=<id>&token=<customer JWT>`. Leaflet is served from the app itself (`app/static/leaflet`, BSD-2).

## Bonus

- **Batching:** a rider carrying one not-yet-picked-up order is preferred for a second order whose restaurant is within
  0.5 km and whose drop adds ≤ 2 km detour; both orders get a shared `batch_id`.
- **Surge-aware:** surge factor = waiting READY orders / online riders. Above 1, radius widens to `DISPATCH_MAX_RADIUS_KM`
  and batch-compatible riders get a stronger preference. Visible at `/api/ops/stats`.
- **Rate limiting:** Redis fixed window per token/IP (`RATE_LIMIT_PER_MINUTE`, default 5000), 429 in the standard
  error format. Exempt: eval hooks, the payment webhook, SSE, and the rider hot paths (location pings and offer
  polling), so high-frequency simulators are never throttled.

## Design decisions / deviations

- Payment gates `PLACED → ACCEPTED` via `payment_status` rather than adding a `PENDING_PAYMENT` state, keeping the
  brief's state list exact.
- Assignment doesn't add a status: the order stays `READY` with `rider_id` set (brief's list has no ASSIGNED).
- `ts` on pings is capped at server time; the server clock decides offline status.
- Tables are created on startup (`create_all`) for a one-command deploy; Alembic would be the next step for migrations.

## AI usage log

I used Claude (Anthropic) as a coding assistant throughout. Being explicit about what it did:

| Area | What AI did | What I did |
|---|---|---|
| Stack and architecture | Compared FastAPI / DRF / Spring Boot; proposed the ports-and-adapters layout and the DB-guarded dispatch design | Chose the stack and asked for a loosely coupled design |
| Implementation | Generated most of the application code, the tests and the simulator | Directed scope, reviewed the code, asked for changes (e.g. the decline endpoint) |
| Debugging | Found that parallel workers could over-offer a rider and added offer release | Ran the tests and the simulator |
| Deployment and verification | Wrote the Dockerfile, CI and deployment steps | Deployed to Railway, configured the env, ran the eval hook and the live load test |
| Docs | Drafted README and ARCHITECTURE.md | Reviewed and edited |

The runtime AI feature (`/api/support/ask`) can call the Anthropic API when `ANTHROPIC_API_KEY` is set. Its answers are
restricted to tool results, so it never invents an order status.
