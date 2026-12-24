"""Rider location ingestion + live tracking snapshots (status, rider position, ETA)."""
import time

from sqlalchemy import select

from app.config import Settings
from app.core.errors import Unprocessable
from app.core.security import Principal, ensure_self_or_admin
from app.db.models import Database, Order, Rider
from app.domain.geo import eta_seconds
from app.domain.order_state import OrderStatus
from app.ports.interfaces import EventBus, LocationStore

ORDER_CHANNEL = "order:{}"
RIDER_CHANNEL = "rider:{}"


class TrackingService:
    def __init__(self, db: Database, loc: LocationStore, bus: EventBus, settings: Settings):
        self.db, self.loc, self.bus, self.cfg = db, loc, bus, settings

    async def ingest_ping(self, p: Principal, rider_id: str, lat: float, lng: float, ts: float | None = None) -> dict:
        ensure_self_or_admin(p, rider_id)
        if not (-90 <= lat <= 90 and -180 <= lng <= 180):
            raise Unprocessable("Invalid coordinates", code="INVALID_COORDINATES")
        now = time.time()
        ts = min(ts or now, now)  # never trust a future client clock
        async with self.db.session() as s:
            if not await s.get(Rider, rider_id):
                raise Unprocessable("Unknown rider", code="UNKNOWN_RIDER")
            active = list(await s.scalars(select(Order).where(
                Order.rider_id == rider_id, Order.status.in_([OrderStatus.READY, OrderStatus.PICKED_UP]))))
        pos = await self.loc.upsert(rider_id, lat, lng, ts)
        for o in active:
            await self.bus.publish(ORDER_CHANNEL.format(o.id), {"type": "location", **self._snapshot(o, pos)})
        return {"rider_id": rider_id, "lat": lat, "lng": lng, "ts": ts, "speed_kmh": pos.speed_kmh,
                "active_orders": [o.id for o in active]}

    async def snapshot(self, o: Order) -> dict:
        pos = await self.loc.get(o.rider_id) if o.rider_id else None
        return self._snapshot(o, pos)

    def _snapshot(self, o: Order, pos) -> dict:
        speed = (pos.speed_kmh if pos and pos.speed_kmh else None) or self.cfg.default_speed_kmh
        status = OrderStatus(o.status)
        eta = None
        if status in (OrderStatus.READY, OrderStatus.PICKED_UP) and pos:
            eta = eta_seconds(rider=(pos.lat, pos.lng), pickup=(o.pickup_lat, o.pickup_lng),
                              drop=(o.drop_lat, o.drop_lng), picked_up=status == OrderStatus.PICKED_UP, speed_kmh=speed)
        elif status in (OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.READY):
            # no rider yet: prep buffer + typical pickup-to-door ride
            travel = eta_seconds(rider=(o.pickup_lat, o.pickup_lng), pickup=(o.pickup_lat, o.pickup_lng),
                                 drop=(o.drop_lat, o.drop_lng), picked_up=True, speed_kmh=self.cfg.default_speed_kmh)
            prep = 0 if status == OrderStatus.READY else self.cfg.prep_buffer_minutes * 60 * (2 if status == OrderStatus.PLACED else 1)
            eta = int(travel + prep + (120 if status != OrderStatus.READY or not o.rider_id else 0))
        elif status == OrderStatus.DELIVERED:
            eta = 0
        now = time.time()
        return {
            "order_id": o.id,
            "status": o.status,
            "rider_id": o.rider_id,
            "rider": {"lat": pos.lat, "lng": pos.lng, "ts": pos.ts, "speed_kmh": pos.speed_kmh} if pos else None,
            "eta_seconds": eta,
            "eta_at": now + eta if eta is not None else None,
            "at": now,
        }
