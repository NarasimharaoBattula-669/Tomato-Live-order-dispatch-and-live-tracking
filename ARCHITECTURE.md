# Architecture

## System diagram

```mermaid
flowchart LR
  subgraph Clients
    C[Customer]
    R[Restaurant]
    D[Rider app]
    P[Payment provider]
  end

  subgraph API["API process (FastAPI)"]
    direction TB
    RT[Routes + auth + validation]
    SV[Services<br/>orders · payments · dispatch · tracking · support]
    EV[Domain event dispatcher]
    W[Dispatch worker<br/>consumers · sweeper · promoter]
  end

  C -->|orders, SSE track, support| RT
  R -->|status| RT
  D -->|location 5s, offers, accept/decline| RT
  P -->|signed webhook| RT
  RT --> SV --> EV
  EV -->|READY| Q[(Redis Stream<br/>dispatch:stream)]
  Q --> W
  W -->|GEOSEARCH| G[(Redis GEO<br/>riders:geo + riders:seen)]
  W -->|offer rows| PG[(PostgreSQL)]
  SV -->|guarded UPDATEs| PG
  EV -->|PUBLISH order:id| PS[(Redis Pub/Sub)]
  PS -->|SSE| C
```

The worker runs in the same process by default (`RUN_WORKERS=true`), or on its own with `python -m app.workers.dispatcher`.
The API never runs dispatch inside a request: it only enqueues.

## Layers (ports & adapters)

```
app/domain     pure logic: state machine, geo/ETA, event dispatcher        (no I/O)
app/ports      interfaces: LocationStore, EventBus, DispatchQueue, RateLimiter
app/adapters   Redis implementations of the ports
app/services   use cases; depend on ports + DB models only
app/workers    background loops; depend on services
app/api        HTTP layer; depends on services
app/container  composition root — the only module that knows concrete adapters
```
Cross-module reactions (READY → enqueue dispatch, any change → push SSE) are wired as event handlers in `container.py`,
so orders don't import dispatch and dispatch doesn't import tracking.

## Data model

```mermaid
erDiagram
  users ||--o| riders : "role=rider"
  users ||--o{ orders : "customer / restaurant / rider"
  orders ||--o{ offers : ""
  orders ||--o{ order_events : ""
  orders ||--o| idempotency_keys : ""
  payment_events }o--|| orders : "order_id"

  users { string id PK  string role  string name  float lat  float lng }
  riders { string id PK,FK  int capacity  int load }
  orders { string id PK  string customer_id FK  string restaurant_id FK  string rider_id FK "nullable"
           string status  string payment_status  numeric total  json items
           float pickup_lat  float pickup_lng  float drop_lat  float drop_lng  string batch_id
           float created_at  float ready_at  float assigned_at  float picked_up_at  float delivered_at  float promised_by }
  offers { string id PK  string order_id FK  string rider_id FK  string status "pending|accepted|expired|declined|released|cancelled"
           float distance_km  float expires_at }
  idempotency_keys { string customer_id PK  string key PK  string request_hash  string order_id FK }
  payment_events { string id PK "provider event id"  string type  string order_id  numeric amount  string outcome }
  order_events { bigint id PK  string order_id FK  string type  json data  float at }
```

Key constraints:
- `offers`: **partial unique index** on `order_id WHERE status='pending'`, so an order can have at most one live offer.
- `idempotency_keys`: PK `(customer_id, key)`, so a reused key can never create a second order.
- `payment_events`: PK = provider event id, so a replayed webhook can't be processed twice.

Redis keys:

| Key | Type | Purpose |
|---|---|---|
| `riders:geo` | GEO | online riders, nearest-rider search |
| `riders:seen` | ZSET | last ping time → 60s offline eviction (atomic Lua) |
| `rider:{id}:pos` | HASH | lat, lng, ts, current speed (stall detection), travel speed while moving (ETA) |
| `dispatch:stream` | STREAM + group | dispatch jobs, at-least-once delivery |
| `dispatch:delayed` | ZSET | retry backoff when no rider is free |
| `order:{id}` | Pub/Sub | live tracking fan-out to SSE |
| `rl:{key}:{window}` | STRING | rate-limit counters |

## Key flows

**Dispatch:** READY → `XADD` → worker `GEOSEARCH`es within radius, filters `load + pending < capacity`, ranks untried
riders first then by distance (with a batching bonus) → inserts one offer (`INSERT … SELECT WHERE order still READY and
unassigned`). Expiry (1s sweep), decline and release all re-enqueue the order straight away.

**Accept (one transaction):**
1. `UPDATE offers SET status='accepted' WHERE id=? AND status='pending' AND expires_at > now`
2. `UPDATE riders SET load=load+1 WHERE id=? AND load < capacity`
3. `UPDATE orders SET rider_id=? WHERE id=? AND rider_id IS NULL AND status='READY'`

If any step updates 0 rows, the whole transaction rolls back and the call returns 409.

## Trade-offs

| Decision | Why | Cost / alternative |
|---|---|---|
| Correctness enforced by **conditional SQL updates**, not distributed locks | Simple, race-proof, works with any number of workers/replicas | Contention on hot rows; at very high scale, shard by zone |
| **One live offer per order** (sequential offering) | Matches the brief (30s then next rider); no wasted rider attention | Slower than broadcast-to-N when riders ignore offers; decline endpoint mitigates |
| **Redis GEO** for locations | O(log N) writes at 20 pings/s, fast radius search, TTL-like eviction via ZSET | Not durable; positions are ephemeral by nature. PostGIS only if we need history |
| **Redis Streams** for the queue | Consumer groups, ack, reclaim of crashed consumers, no extra infra | Not Kafka-scale retention; adapter swap if needed |
| Payment as `payment_status` gate, not a new state | Keeps the brief's state list exact | One extra column check in the transition guard |
| No `ASSIGNED` state | Brief's list has none; `rider_id` + `assigned_at` carry it | Clients read `rider_id` to know assignment |
| SSE over WebSocket | One-way server→client is all tracking needs; works with plain HTTP/proxies | No client→server messages on the same channel |
| ETA = haversine × 1.3 ÷ EWMA speed | No external routing API, deterministic, testable | Less accurate than a road-graph router |
| Deterministic AI fallback | Support never invents a status and works without an API key | Less natural phrasing than the LLM path |
| `create_all` at startup | One-command deploy for evaluation | Use Alembic migrations in production |

## Scaling path (beyond 50k orders/day)

- Run more API replicas and worker processes. Correctness already lives in the DB, so no extra coordination is needed.
- Partition dispatch by geo zone (stream and GEO key per zone) to cut contention and search size.
- Move Pub/Sub to Redis Cluster or a dedicated broker for SSE fan-out. Put SSE behind a gateway tier.
- Read replicas for `GET /orders`. Archive `order_events`.
