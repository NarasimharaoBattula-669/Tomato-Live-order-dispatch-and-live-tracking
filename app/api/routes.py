import asyncio
import hashlib
import json
import math
import random
import time

from fastapi import APIRouter, Depends, Header, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

from app.api.schemas import (CreateOrder, DeclineOffer, ErrorOut, EvalActorsRequest, LocationPing, OrderOut, StatusUpdate,
                             SupportQuestion)
from app.container import Container
from app.core.errors import NotFound, error_body
from app.core.security import Principal, Role, current_principal, issue_token, require_roles
from app.db.models import Rider, User
from app.services.orders import order_to_dict
from app.services.tracking import ORDER_CHANNEL

ERRORS = {400: {"model": ErrorOut}, 401: {"model": ErrorOut}, 403: {"model": ErrorOut}, 404: {"model": ErrorOut},
          409: {"model": ErrorOut}, 422: {"model": ErrorOut}}

router = APIRouter(prefix="/api", responses=ERRORS)


def c(request: Request) -> Container:
    return request.app.state.container


# ---------------- orders ----------------
@router.post("/orders", status_code=201, response_model=OrderOut, tags=["orders"],
             summary="Place an order (idempotent via Idempotency-Key)")
async def create_order(body: CreateOrder, response: Response, request: Request,
                       idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=255),
                       p: Principal = Depends(require_roles(Role.CUSTOMER))):
    order, replayed = await c(request).orders.create(p, body.model_dump(exclude_none=True), idempotency_key)
    if replayed:
        response.headers["Idempotent-Replayed"] = "true"
    return order


@router.get("/orders/{order_id}", response_model=OrderOut, tags=["orders"])
async def get_order(order_id: str, request: Request, p: Principal = Depends(current_principal)):
    return order_to_dict(await c(request).orders.get(p, order_id))


@router.post("/orders/{order_id}/status", response_model=OrderOut, tags=["orders"],
             summary="Move an order through the state machine",
             description="PLACED→ACCEPTED (restaurant, requires payment)→READY (restaurant)→PICKED_UP (assigned rider)→"
                         "DELIVERED (assigned rider). CANCELLED: customer while PLACED; restaurant while PLACED/ACCEPTED; "
                         "admin before DELIVERED. Illegal moves → 409 ILLEGAL_TRANSITION.")
async def update_status(order_id: str, body: StatusUpdate, request: Request, p: Principal = Depends(current_principal)):
    return await c(request).orders.transition(p, order_id, body.status, body.reason)


@router.get("/orders/{order_id}/events", tags=["orders"], summary="Order audit timeline")
async def order_events(order_id: str, request: Request, p: Principal = Depends(current_principal)):
    await c(request).orders.get(p, order_id)
    return {"events": await c(request).orders.timeline(order_id)}


@router.get("/orders/{order_id}/track", tags=["tracking"], summary="Live tracking (Server-Sent Events)",
            description="Auth via `Authorization: Bearer` or `?token=` (EventSource can't set headers). "
                        "Events: `snapshot` first, then `location`, `order.status_changed`, `order.rider_assigned`, "
                        "`order.paid`. Each data payload: {order_id,status,rider_id,rider{lat,lng,ts,speed_kmh},eta_seconds,eta_at}. "
                        "Comment heartbeat every 15s.")
async def track(order_id: str, request: Request, p: Principal = Depends(current_principal)):
    ct = c(request)
    order = await ct.orders.get(p, order_id)
    first = await ct.tracking.snapshot(order)

    async def stream():
        yield f"event: snapshot\ndata: {json.dumps(first)}\n\n"
        if first["status"] in ("DELIVERED", "CANCELLED"):
            return
        idle = 0
        async for msg in ct.tracking.bus.subscribe(ORDER_CHANNEL.format(order_id)):
            if await request.is_disconnected():
                break
            if msg.get("type") == "_tick":
                idle += 1
                if idle >= 15:
                    idle = 0
                    yield ": keep-alive\n\n"
                continue
            yield f"event: {msg['type']}\ndata: {json.dumps(msg)}\n\n"
            if msg.get("status") in ("DELIVERED", "CANCELLED"):
                break

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ---------------- riders ----------------
@router.post("/riders/{rider_id}/location", tags=["riders"], summary="Location ping (every ~5s)")
async def rider_location(rider_id: str, body: LocationPing, request: Request,
                         p: Principal = Depends(require_roles(Role.RIDER))):
    return await c(request).tracking.ingest_ping(p, rider_id, body.lat, body.lng, body.ts)


@router.get("/riders/{rider_id}/offers", tags=["riders"])
async def rider_offers(rider_id: str, request: Request, p: Principal = Depends(require_roles(Role.RIDER))):
    return {"offers": await c(request).dispatch.list_offers(p, rider_id)}


@router.post("/riders/{rider_id}/offers/{offer_id}/accept", tags=["riders"],
             summary="Accept an offer (atomic: 409 if expired, already assigned or at capacity)")
async def accept_offer(rider_id: str, offer_id: str, request: Request, p: Principal = Depends(require_roles(Role.RIDER))):
    return await c(request).dispatch.accept(p, rider_id, offer_id)


@router.post("/riders/{rider_id}/offers/{offer_id}/decline", tags=["riders"],
             summary="Decline an offer — the order is re-offered to the next rider immediately")
async def decline_offer(rider_id: str, offer_id: str, request: Request, body: DeclineOffer | None = None,
                        p: Principal = Depends(require_roles(Role.RIDER))):
    return await c(request).dispatch.decline(p, rider_id, offer_id, body.reason if body else None)


# ---------------- payments ----------------
@router.post("/payments/webhook", tags=["payments"],
             summary="Mock provider webhook. X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw body>')>")
async def payment_webhook(request: Request, x_signature: str | None = Header(default=None, alias="X-Signature")):
    raw = await request.body()
    return await c(request).payments.handle_webhook(raw, x_signature)


# ---------------- support (AI) ----------------
@router.post("/support/ask", tags=["support"], summary="Ask 'where is my order?' / 'why is it late?'")
async def support_ask(body: SupportQuestion, request: Request, p: Principal = Depends(current_principal)):
    return await c(request).support.ask(p, body.question, body.order_id)


@router.get("/ops/delays", tags=["ops"], summary="Delay reason classification for active orders")
async def ops_delays(request: Request, _: Principal = Depends(require_roles(Role.ADMIN))):
    return {"delays": await c(request).support.ops_delays()}


@router.get("/ops/stats", tags=["ops"])
async def ops_stats(request: Request, _: Principal = Depends(require_roles(Role.ADMIN))):
    ct = c(request)
    return {"worker": ct.worker.stats, "queue_depth": await ct.dispatch.queue.depth(),
            "online_riders": await ct.dispatch.loc.online_count(), "surge_factor": await ct.dispatch.surge_factor()}


# ---------------- eval hooks ----------------
eval_router = APIRouter(prefix="/api/eval", tags=["eval"])


def _jitter(lat: float, lng: float, km: float) -> tuple[float, float]:
    r, t = km * math.sqrt(random.random()), random.random() * 2 * math.pi
    return lat + (r / 111.0) * math.cos(t), lng + (r / (111.0 * math.cos(math.radians(lat)))) * math.sin(t)


@eval_router.post("/actors", summary="Create test actors (enabled with ENABLE_EVAL=true)")
async def eval_actors(body: EvalActorsRequest, request: Request):
    ct = c(request)
    if not ct.settings.enable_eval:
        raise NotFound("Not found")
    out: dict[str, list] = {"riders": [], "restaurants": [], "customers": []}
    positions = []
    async with ct.db.session() as s:
        for role, n, key in ((Role.RIDER, body.riders, "riders"), (Role.RESTAURANT, body.restaurants, "restaurants"),
                             (Role.CUSTOMER, body.customers, "customers"), (Role.ADMIN, body.admins, "admins")):
            for i in range(n):
                lat, lng = _jitter(body.near.lat, body.near.lng, body.spread_km)
                u = User(role=role, name=f"{role}-{i}", lat=lat, lng=lng)
                s.add(u)
                await s.flush()
                item = {"id": u.id, "token": issue_token(u.id, role)}
                if role == Role.RIDER:
                    s.add(Rider(id=u.id, capacity=body.rider_capacity, load=0))
                    item["capacity"] = body.rider_capacity
                    positions.append((u.id, lat, lng))
                out.setdefault(key, []).append(item)
        await s.commit()
    now = time.time()
    await asyncio.gather(*(ct.dispatch.loc.upsert(rid, lat, lng, now) for rid, lat, lng in positions))
    return out


def install_rate_limit(app, get_container) -> None:
    @app.middleware("http")
    async def _rl(request: Request, call_next):
        ct = get_container()
        path = request.url.path
        # Exempt: test hooks, provider webhooks, long-lived SSE, and rider hot paths (5s pings + offer polling).
        hot = "/track" in path or (path.startswith("/api/riders/") and path.endswith(("/location", "/offers")))
        if ct and path.startswith("/api/") and not path.startswith(("/api/eval", "/api/payments")) and not hot:
            auth = request.headers.get("authorization", "")
            key = hashlib.sha1(auth.encode()).hexdigest() if auth else (request.client.host if request.client else "anon")
            ok, remaining = await ct.rate_limiter.hit(key, ct.settings.rate_limit_per_minute, 60)
            if not ok:
                return JSONResponse(error_body("RATE_LIMITED", "Too many requests"), status_code=429,
                                    headers={"Retry-After": "60"})
            resp = await call_next(request)
            resp.headers["X-RateLimit-Remaining"] = str(remaining)
            return resp
        return await call_next(request)

