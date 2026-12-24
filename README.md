# Tomato Live — order dispatch & live tracking backend

FastAPI · PostgreSQL · Redis (GEO, Streams, Pub/Sub, Lua) · SSE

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

## Run

```bash
docker compose up --build          # API on :8000, docs at http://localhost:8000/docs
python sim/simulator.py --base http://localhost:8000 --riders 100 --orders 200   # G2
pytest -q                          # needs Postgres + Redis (see TEST_DATABASE_URL / TEST_REDIS_URL)
```

Deployment env: `ENABLE_EVAL=true`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`, `DATABASE_URL`, `REDIS_URL`, `JWT_SECRET`. See `.env.example`.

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
| POST | `/api/eval/actors` | test hook (`ENABLE_EVAL=true`); also accepts optional `admins: n`, `spread_km` |

Order create body: `{"restaurant_id", "items":[{"name","qty","price"}], "total?", "dropoff?":{"lat","lng"}}` —
`total` is computed from items if omitted; `dropoff` defaults to the customer's location.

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
speed (EWMA of recent pings, floor 10 km/h, default 20 km/h). Before a rider exists: prep buffer + ride time.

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
`sim/simulator.py` against a live server — 200/200 assigned, 0 double assignments, p95 READY→assigned 2.8s.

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

## Bonus

- **Batching:** a rider carrying one not-yet-picked-up order is preferred for a second order whose restaurant is within
  0.5 km and whose drop adds ≤ 2 km detour; both orders get a shared `batch_id`.
- **Surge-aware:** surge factor = waiting READY orders / online riders. Above 1, radius widens to `DISPATCH_MAX_RADIUS_KM`
  and batch-compatible riders get a stronger preference. Visible at `/api/ops/stats`.
- **Rate limiting:** Redis fixed window per token/IP (`RATE_LIMIT_PER_MINUTE`), 429 in the standard error format.
  Eval hooks, the webhook and SSE are exempt.

## Design decisions / deviations

- Payment gates `PLACED → ACCEPTED` via `payment_status` rather than adding a `PENDING_PAYMENT` state, keeping the
  brief's state list exact.
- Assignment doesn't add a status: the order stays `READY` with `rider_id` set (brief's list has no ASSIGNED).
- `ts` on pings is capped at server time; the server clock decides offline status.
- Tables are created on startup (`create_all`) for a one-command deploy; Alembic would be the next step for migrations.
