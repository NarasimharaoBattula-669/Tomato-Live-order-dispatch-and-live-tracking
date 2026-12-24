"""Composition root: the only place that knows concrete adapters. Everything else depends on ports."""
from dataclasses import dataclass

import redis.asyncio as aioredis

from app.adapters.redis_adapters import RedisEventBus, RedisLocationStore, RedisRateLimiter, RedisStreamQueue
from app.config import Settings, get_settings
from app.core.security import Principal, Role
from app.db.models import Database
from app.domain.events import DomainEvent, EventDispatcher
from app.domain.order_state import OrderStatus
from app.services.dispatch import DispatchService
from app.services.orders import OrderService
from app.services.payments import PaymentService
from app.services.support import SupportService
from app.services.tracking import ORDER_CHANNEL, RIDER_CHANNEL, TrackingService
from app.workers.dispatcher import DispatchWorker


@dataclass
class Container:
    settings: Settings
    db: Database
    redis: aioredis.Redis
    events: EventDispatcher
    orders: OrderService
    payments: PaymentService
    dispatch: DispatchService
    tracking: TrackingService
    support: SupportService
    rate_limiter: RedisRateLimiter
    worker: DispatchWorker

    async def close(self) -> None:
        await self.redis.aclose()
        await self.db.dispose()


def wire_event_handlers(c: Container) -> None:
    """Cross-module reactions live here, so modules never import each other."""
    queue = c.dispatch.queue
    bus = c.tracking.bus

    async def push_order_update(e: DomainEvent) -> None:
        o = await c.orders.get(_SYSTEM, e.order_id)
        snap = await c.tracking.snapshot(o)
        await bus.publish(ORDER_CHANNEL.format(e.order_id), {"type": e.name, **snap})

    async def on_status(e: DomainEvent) -> None:
        if e.data.get("to") == OrderStatus.READY:
            await queue.enqueue(e.order_id)

    async def on_offer(e: DomainEvent) -> None:
        await bus.publish(RIDER_CHANNEL.format(e.data["rider_id"]), {"type": "offer.created", "order_id": e.order_id,
                                                                     "offer_id": e.data["offer_id"]})

    for name in ("order.status_changed", "order.paid", "order.rider_assigned"):
        c.events.on(name, push_order_update)
    c.events.on("order.status_changed", on_status)
    c.events.on("offer.created", on_offer)


_SYSTEM = Principal(id="system", role=Role.ADMIN)


async def build_container(settings: Settings | None = None) -> Container:
    s = settings or get_settings()
    db = Database(s.database_url)
    await db.create_all()
    r = aioredis.from_url(s.redis_url, decode_responses=True, max_connections=200)
    events = EventDispatcher()
    loc, bus, queue = RedisLocationStore(r, default_speed_kmh=s.default_speed_kmh), RedisEventBus(r), RedisStreamQueue(r)
    orders = OrderService(db, events)
    tracking = TrackingService(db, loc, bus, s)
    dispatch = DispatchService(db, loc, queue, events, s)
    c = Container(
        settings=s, db=db, redis=r, events=events, orders=orders,
        payments=PaymentService(db, events, s.webhook_secret, s.webhook_tolerance_seconds),
        dispatch=dispatch, tracking=tracking, support=SupportService(db, orders, tracking, loc, s),
        rate_limiter=RedisRateLimiter(r), worker=DispatchWorker(dispatch, queue, loc, s),
    )
    wire_event_handlers(c)
    return c
