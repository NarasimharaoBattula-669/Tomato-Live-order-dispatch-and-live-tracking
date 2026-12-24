"""Live tracking demo.

GET  /demo                 Leaflet map page that subscribes to /api/orders/:id/track (SSE).
                           Open with ?order=<id>&token=<customer JWT> to watch any order.
POST /api/eval/demo        (ENABLE_EVAL only) runs one full delivery in the background through the real
                           services: order -> signed webhook -> ACCEPTED -> READY -> dispatch offer ->
                           accept -> rider drives (1 ping/s) -> PICKED_UP -> DELIVERED.
"""
import asyncio
import json
import math
import random
import time
import uuid
from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from app.core.errors import NotFound
from app.core.security import Principal, Role, issue_token
from app.db.models import Rider, User
from app.domain.order_state import OrderStatus
from app.services.payments import sign

router = APIRouter()
_PAGE = (Path(__file__).parent / "demo.html").read_text()
_running: set[asyncio.Task] = set()

CENTER = (12.9716, 77.5946)
DEMO_SPEED_KMH = 60.0  # sped up so a demo finishes in ~2 minutes


@router.get("/demo", include_in_schema=False)
async def demo_page():
    return HTMLResponse(_PAGE)


def _offset(lat: float, lng: float, km: float, bearing_deg: float) -> tuple[float, float]:
    b = math.radians(bearing_deg)
    return lat + km / 111.0 * math.cos(b), lng + km / (111.0 * math.cos(math.radians(lat))) * math.sin(b)


def _step(lat, lng, tlat, tlng, km):
    dy, dx = (tlat - lat) * 111.0, (tlng - lng) * 111.0 * math.cos(math.radians(lat))
    d = math.hypot(dx, dy)
    if d <= km:
        return tlat, tlng, True
    f = km / d
    return lat + (tlat - lat) * f, lng + (tlng - lng) * f, False


@router.post("/api/eval/demo", tags=["eval"], summary="Start a self-driving demo delivery (ENABLE_EVAL only)")
async def start_demo(request: Request):
    ct = request.app.state.container
    if not ct.settings.enable_eval:
        raise NotFound("Not found")
    base = random.uniform(0, 360)
    rest_pos = _offset(*CENTER, 0.3, base)
    cust_pos = _offset(*rest_pos, 2.0, base + 140)
    rider_pos = _offset(*rest_pos, 1.2, base - 100)
    async with ct.db.session() as s:
        cust = User(role=Role.CUSTOMER, name="demo-customer", lat=cust_pos[0], lng=cust_pos[1])
        rest = User(role=Role.RESTAURANT, name="demo-restaurant", lat=rest_pos[0], lng=rest_pos[1])
        rider = User(role=Role.RIDER, name="demo-rider", lat=rider_pos[0], lng=rider_pos[1])
        s.add_all([cust, rest, rider])
        await s.flush()
        s.add(Rider(id=rider.id, capacity=2, load=0))
        await s.commit()
    pc, pr, pd = Principal(cust.id, Role.CUSTOMER), Principal(rest.id, Role.RESTAURANT), Principal(rider.id, Role.RIDER)
    await ct.tracking.ingest_ping(pd, rider.id, *rider_pos)
    order, _ = await ct.orders.create(pc, {"restaurant_id": rest.id, "items": [{"name": "Masala dosa", "qty": 2, "price": 120}]},
                                      f"demo-{uuid.uuid4().hex}")

    async def run():
        try:
            await asyncio.sleep(3)  # give the page time to connect
            raw = json.dumps({"id": f"evt_demo_{uuid.uuid4().hex}", "type": "payment.succeeded",
                              "data": {"order_id": order["id"], "amount": order["total"]}}).encode()
            t = int(time.time())
            await ct.payments.handle_webhook(raw, f"t={t},v1={sign(ct.settings.webhook_secret, t, raw)}")
            await asyncio.sleep(2)
            await ct.orders.transition(pr, order["id"], OrderStatus.ACCEPTED)
            await asyncio.sleep(4)
            await ct.orders.transition(pr, order["id"], OrderStatus.READY)
            lat, lng = rider_pos
            stage, step_km = "waiting", DEMO_SPEED_KMH / 3600
            deadline = time.time() + 300
            while time.time() < deadline:
                if stage == "waiting":
                    offers = await ct.dispatch.list_offers(pd, rider.id)
                    mine = [o for o in offers if o["order_id"] == order["id"]]
                    if mine:
                        await asyncio.sleep(2)  # "rider reads the offer"
                        await ct.dispatch.accept(pd, rider.id, mine[0]["offer_id"])
                        stage = "to_pickup"
                else:
                    target = rest_pos if stage == "to_pickup" else cust_pos
                    lat, lng, arrived = _step(lat, lng, *target, step_km)
                    await ct.tracking.ingest_ping(pd, rider.id, lat, lng)
                    if arrived and stage == "to_pickup":
                        await asyncio.sleep(2)
                        await ct.orders.transition(pd, order["id"], OrderStatus.PICKED_UP)
                        stage = "to_drop"
                    elif arrived:
                        await ct.orders.transition(pd, order["id"], OrderStatus.DELIVERED)
                        return
                await asyncio.sleep(1)
        except Exception:  # demo must never take the app down
            import logging
            logging.getLogger("tomato.demo").exception("demo run failed")

    task = asyncio.create_task(run())
    _running.add(task)
    task.add_done_callback(_running.discard)
    return {"order_id": order["id"], "customer_token": issue_token(cust.id, Role.CUSTOMER),
            "watch": f"/demo?order={order['id']}&token={issue_token(cust.id, Role.CUSTOMER)}"}
