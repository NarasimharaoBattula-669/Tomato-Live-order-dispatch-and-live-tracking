import hashlib
import json
import time
from decimal import Decimal

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from app.core.errors import Conflict, Forbidden, NotFound, Unprocessable
from app.core.security import Principal, Role
from app.db.models import Database, IdempotencyKey, Offer, Order, OrderEvent, Rider, User
from app.domain.events import DomainEvent, EventDispatcher
from app.domain.order_state import OrderStatus, PaymentStatus, check_transition

PROMISE_MINUTES = 35

_STAMP = {
    OrderStatus.ACCEPTED: "accepted_at",
    OrderStatus.READY: "ready_at",
    OrderStatus.PICKED_UP: "picked_up_at",
    OrderStatus.DELIVERED: "delivered_at",
    OrderStatus.CANCELLED: "cancelled_at",
}


def order_to_dict(o: Order) -> dict:
    return {
        "id": o.id,
        "status": o.status,
        "total": float(o.total),
        "currency": o.currency,
        "payment_status": o.payment_status,
        "customer_id": o.customer_id,
        "restaurant_id": o.restaurant_id,
        "rider_id": o.rider_id,
        "batch_id": o.batch_id,
        "items": o.items,
        "pickup": {"lat": o.pickup_lat, "lng": o.pickup_lng},
        "dropoff": {"lat": o.drop_lat, "lng": o.drop_lng},
        "cancel_reason": o.cancel_reason,
        "created_at": o.created_at,
        "updated_at": o.updated_at,
        "promised_by": o.promised_by,
        "timeline": {k: getattr(o, k) for k in
                     ("paid_at", "accepted_at", "ready_at", "assigned_at", "picked_up_at", "delivered_at", "cancelled_at")},
    }


def request_fingerprint(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


class OrderService:
    def __init__(self, db: Database, events: EventDispatcher):
        self.db = db
        self.events = events

    # ---------- create (idempotent) ----------
    async def create(self, p: Principal, payload: dict, idem_key: str) -> tuple[dict, bool]:
        if p.role not in (Role.CUSTOMER, Role.ADMIN):
            raise Forbidden("Only customers can place orders")
        customer_id = payload.get("customer_id") if p.role == Role.ADMIN and payload.get("customer_id") else p.id
        fp = request_fingerprint(payload)

        replay = await self._replay(customer_id, idem_key, fp)
        if replay:
            return replay, True

        async with self.db.session() as s:
            restaurant = await s.get(User, payload["restaurant_id"])
            if not restaurant or restaurant.role != Role.RESTAURANT:
                raise NotFound("Restaurant not found", code="RESTAURANT_NOT_FOUND")
            customer = await s.get(User, customer_id)
            if not customer:
                raise NotFound("Customer not found")
            drop = payload.get("dropoff") or {}
            drop_lat, drop_lng = drop.get("lat", customer.lat), drop.get("lng", customer.lng)
            if drop_lat is None or drop_lng is None:
                raise Unprocessable("dropoff location required", code="DROPOFF_REQUIRED")
            items = payload.get("items") or []
            total = payload.get("total")
            if total is None:
                total = sum(Decimal(str(i["price"])) * int(i.get("qty", 1)) for i in items)
            now = time.time()
            order = Order(
                customer_id=customer_id, restaurant_id=restaurant.id, status=OrderStatus.PLACED,
                payment_status=PaymentStatus.PENDING, total=Decimal(str(total)), items=items,
                pickup_lat=restaurant.lat, pickup_lng=restaurant.lng, drop_lat=drop_lat, drop_lng=drop_lng,
                created_at=now, updated_at=now, promised_by=now + PROMISE_MINUTES * 60,
            )
            s.add(order)
            await s.flush()
            s.add(IdempotencyKey(customer_id=customer_id, key=idem_key, request_hash=fp, order_id=order.id))
            s.add(OrderEvent(order_id=order.id, type="order.placed", data={"total": float(order.total)}))
            try:
                await s.commit()
            except IntegrityError:
                await s.rollback()
                replay = await self._replay(customer_id, idem_key, fp)
                if replay:
                    return replay, True
                raise
        await self.events.emit(DomainEvent("order.placed", order.id, {"customer_id": customer_id}))
        return order_to_dict(order), False

    async def _replay(self, customer_id: str, key: str, fp: str) -> dict | None:
        async with self.db.session() as s:
            row = await s.get(IdempotencyKey, (customer_id, key))
            if not row:
                return None
            if row.request_hash != fp:
                raise Unprocessable("Idempotency-Key reused with a different request body", code="IDEMPOTENCY_KEY_MISMATCH")
            return order_to_dict(await s.get(Order, row.order_id))

    # ---------- read ----------
    async def get(self, p: Principal, order_id: str) -> Order:
        async with self.db.session() as s:
            o = await s.get(Order, order_id)
            if not o:
                raise NotFound("Order not found")
            if not await self._can_view(s, p, o):
                raise NotFound("Order not found")  # don't leak existence
            return o

    async def _can_view(self, s, p: Principal, o: Order) -> bool:
        if p.role == Role.ADMIN:
            return True
        if p.role == Role.CUSTOMER:
            return o.customer_id == p.id
        if p.role == Role.RESTAURANT:
            return o.restaurant_id == p.id
        if p.role == Role.RIDER:
            if o.rider_id == p.id:
                return True
            return bool(await s.scalar(select(Offer.id).where(Offer.order_id == o.id, Offer.rider_id == p.id).limit(1)))
        return False

    # ---------- state machine ----------
    async def transition(self, p: Principal, order_id: str, target: OrderStatus, reason: str | None = None) -> dict:
        async with self.db.session() as s:
            o = await s.get(Order, order_id)
            if not o or not await self._can_view(s, p, o):
                raise NotFound("Order not found")
            current = OrderStatus(o.status)
            owns = {Role.CUSTOMER: o.customer_id, Role.RESTAURANT: o.restaurant_id, Role.RIDER: o.rider_id}.get(p.role) == p.id
            chk = check_transition(current, target, p.role, paid=o.payment_status == PaymentStatus.PAID,
                                   rider_assigned_to_actor=o.rider_id is not None and (o.rider_id == p.id or p.role == Role.ADMIN),
                                   actor_owns_order=owns)
            if not chk.ok:
                status = 403 if chk.code in ("ROLE_NOT_ALLOWED", "FORBIDDEN", "RIDER_NOT_ASSIGNED") else 409
                raise Conflict(chk.message, code=chk.code, status=status,
                               details={"from": current, "to": target})
            now = time.time()
            values = {"status": target, "updated_at": now, _STAMP[target]: now}
            if target == OrderStatus.CANCELLED:
                values["cancel_reason"] = reason or f"cancelled by {p.role}"
            # Lock order everywhere is offers -> rider -> order (same as accept()), so there is no deadlock cycle.
            if target == OrderStatus.CANCELLED:
                await s.execute(update(Offer).where(Offer.order_id == order_id, Offer.status == "pending").values(status="cancelled"))
            # Re-read: an accept() may have assigned a rider after we loaded the order.
            rider_id = await s.scalar(select(Order.rider_id).where(Order.id == order_id))
            if target in (OrderStatus.DELIVERED, OrderStatus.CANCELLED) and rider_id:
                await s.execute(update(Rider).where(Rider.id == rider_id, Rider.load > 0).values(load=Rider.load - 1))
            # optimistic concurrency: only succeeds if status and rider are still what we just read
            res = await s.execute(update(Order).where(Order.id == order_id, Order.status == current,
                                                      Order.rider_id.is_not_distinct_from(rider_id))
                                  .values(**values).execution_options(synchronize_session=False))
            if res.rowcount != 1:
                await s.rollback()  # also undoes the load change above
                raise Conflict("Order was modified concurrently, retry", code="CONCURRENT_UPDATE")
            s.add(OrderEvent(order_id=order_id, type="order.status_changed",
                             data={"from": current, "to": target, "by": p.role, "reason": reason}))
            await s.commit()
            await s.refresh(o)
        await self.events.emit(DomainEvent("order.status_changed", order_id,
                                           {"from": current, "to": target, "rider_id": o.rider_id}))
        return order_to_dict(o)

    async def timeline(self, order_id: str) -> list[dict]:
        async with self.db.session() as s:
            rows = await s.scalars(select(OrderEvent).where(OrderEvent.order_id == order_id).order_by(OrderEvent.id))
            return [{"type": e.type, "data": e.data, "at": e.at} for e in rows]
