"""Dispatch: offer READY orders to the nearest available rider, one live offer at a time.

Safety (enforced by the database, not by worker coordination):
  * one rider per order  -> UPDATE orders ... WHERE rider_id IS NULL AND status='READY'
  * rider capacity       -> UPDATE riders  ... WHERE load < capacity
  * one live offer/order -> partial unique index uq_offer_pending_per_order
All three run inside the accept transaction; if any guard fails everything rolls back.
So any number of dispatch workers / API replicas can run in parallel.
"""
import time
from dataclasses import dataclass

from sqlalchemy import and_, exists, func, insert, literal, select, update
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.core.errors import Conflict, NotFound
from app.core.security import Principal, Role, ensure_self_or_admin
from app.db.models import Database, Offer, Order, OrderEvent, Rider, new_id
from app.domain.events import DomainEvent, EventDispatcher
from app.domain.geo import haversine_km
from app.domain.order_state import OrderStatus
from app.services.orders import order_to_dict
from app.ports.interfaces import DispatchQueue, LocationStore


@dataclass(frozen=True)
class DispatchResult:
    outcome: str  # offered | pending | done | no_rider
    rider_id: str | None = None


class DispatchService:
    def __init__(self, db: Database, loc: LocationStore, queue: DispatchQueue, events: EventDispatcher, settings: Settings):
        self.db, self.loc, self.queue, self.events, self.cfg = db, loc, queue, events, settings

    # ---------- surge ----------
    async def surge_factor(self) -> float:
        """waiting orders per online rider. >1 means demand exceeds supply."""
        online = await self.loc.online_count()
        async with self.db.session() as s:
            waiting = await s.scalar(select(func.count()).select_from(Order)
                                     .where(Order.status == OrderStatus.READY, Order.rider_id.is_(None)))
        return (waiting or 0) / max(online, 1)

    # ---------- offer creation ----------
    async def dispatch(self, order_id: str) -> DispatchResult:
        async with self.db.session() as s:
            o = await s.get(Order, order_id)
            if not o or o.status != OrderStatus.READY or o.rider_id:
                return DispatchResult("done")
            if await s.scalar(select(Offer.id).where(Offer.order_id == order_id, Offer.status == "pending")):
                return DispatchResult("pending")
            tried = dict((await s.execute(
                select(Offer.rider_id, func.max(Offer.created_at)).where(Offer.order_id == order_id).group_by(Offer.rider_id)
            )).all())

        surge = await self.surge_factor()
        radius = self.cfg.dispatch_max_radius_km if surge > 1.0 else self.cfg.dispatch_radius_km
        cands = await self.loc.nearest(o.pickup_lat, o.pickup_lng, radius, 50)
        stale_cutoff = time.time() - self.cfg.rider_offline_seconds
        if not cands:
            return DispatchResult("no_rider")
        ids = [c[0] for c in cands]

        async with self.db.session() as s:
            riders = {r.id: r for r in await s.scalars(select(Rider).where(Rider.id.in_(ids)))}
            pending = dict((await s.execute(
                select(Offer.rider_id, func.count()).where(Offer.rider_id.in_(ids), Offer.status == "pending").group_by(Offer.rider_id)
            )).all())
            active: dict[str, list[Order]] = {}
            for a in await s.scalars(select(Order).where(Order.rider_id.in_(ids), Order.status.in_([OrderStatus.READY, OrderStatus.PICKED_UP]))):
                active.setdefault(a.rider_id, []).append(a)

        ranked = []
        for rid, dist in cands:
            r = riders.get(rid)
            if not r or r.load + pending.get(rid, 0) >= r.capacity:
                continue
            if not await self.loc.is_online(rid, stale_cutoff):
                continue
            score = dist
            if r.load > 0:
                compatible = self.cfg.batching_enabled and self._batch_compatible(o, active.get(rid, []))
                # In surge, batching is strongly preferred: it frees idle riders for other orders.
                score += -(1.5 if surge > 1.0 else 0.75) if compatible else 1.0
            ranked.append((rid in tried, tried.get(rid, 0.0), score, rid, dist))
        if not ranked:
            return DispatchResult("no_rider")
        ranked.sort()  # untried riders first, then best score

        _, _, _, rid, dist = ranked[0]
        return await self._create_offer(o, rid, dist)

    def _batch_compatible(self, new: Order, carrying: list[Order]) -> bool:
        """Same pickup area, not picked up yet, and the second drop adds little detour."""
        if len(carrying) != 1:
            return False
        a = carrying[0]
        if a.status != OrderStatus.READY:
            return False
        if haversine_km(a.pickup_lat, a.pickup_lng, new.pickup_lat, new.pickup_lng) > self.cfg.batch_pickup_radius_km:
            return False
        direct = haversine_km(new.pickup_lat, new.pickup_lng, a.drop_lat, a.drop_lng)
        via = min(
            haversine_km(new.pickup_lat, new.pickup_lng, new.drop_lat, new.drop_lng) + haversine_km(new.drop_lat, new.drop_lng, a.drop_lat, a.drop_lng),
            direct + haversine_km(a.drop_lat, a.drop_lng, new.drop_lat, new.drop_lng),
        )
        return via - direct <= self.cfg.batch_max_detour_km

    async def _create_offer(self, o: Order, rider_id: str, dist: float) -> DispatchResult:
        now = time.time()
        offer_id = new_id()
        still_open = exists().where(and_(Order.id == o.id, Order.status == OrderStatus.READY, Order.rider_id.is_(None)))
        stmt = insert(Offer).from_select(
            ["id", "order_id", "rider_id", "status", "distance_km", "created_at", "expires_at"],
            select(literal(offer_id), literal(o.id), literal(rider_id), literal("pending"), literal(dist),
                   literal(now), literal(now + self.cfg.offer_ttl_seconds)).where(still_open),
        )
        async with self.db.session() as s:
            try:
                res = await s.execute(stmt)
                if res.rowcount != 1:
                    await s.rollback()
                    return DispatchResult("done")
                s.add(OrderEvent(order_id=o.id, type="offer.created", data={"offer_id": offer_id, "rider_id": rider_id, "distance_km": round(dist, 3)}))
                await s.commit()
            except IntegrityError:
                await s.rollback()
                return DispatchResult("pending")  # another worker won the race to offer
        await self.events.emit(DomainEvent("offer.created", o.id, {"offer_id": offer_id, "rider_id": rider_id}))
        return DispatchResult("offered", rider_id)

    # ---------- rider side ----------
    async def list_offers(self, p: Principal, rider_id: str) -> list[dict]:
        ensure_self_or_admin(p, rider_id)
        now = time.time()
        async with self.db.session() as s:
            rows = await s.scalars(select(Offer).where(Offer.rider_id == rider_id, Offer.status == "pending",
                                                       Offer.expires_at > now).order_by(Offer.created_at))
            return [{"offer_id": x.id, "order_id": x.order_id, "expires_at": x.expires_at,
                     "expires_in": round(x.expires_at - now, 1), "distance_km": x.distance_km} for x in rows]

    async def accept(self, p: Principal, rider_id: str, offer_id: str) -> dict:
        if p.role not in (Role.RIDER, Role.ADMIN):
            raise Conflict("Only riders accept offers", code="ROLE_NOT_ALLOWED", status=403)
        ensure_self_or_admin(p, rider_id)
        now = time.time()
        async with self.db.session() as s:
            offer = await s.get(Offer, offer_id)
            if not offer or offer.rider_id != rider_id:
                raise NotFound("Offer not found", code="OFFER_NOT_FOUND")
            # Any Conflict raised below leaves the session un-committed -> full rollback.
            r1 = await s.execute(update(Offer).where(Offer.id == offer_id, Offer.status == "pending", Offer.expires_at > now)
                                 .values(status="accepted"))
            if r1.rowcount != 1:
                code = "OFFER_EXPIRED" if offer.status in ("pending", "expired") else f"OFFER_{offer.status.upper()}"
                raise Conflict("Offer is no longer available", code=code)
            r2 = await s.execute(update(Rider).where(Rider.id == rider_id, Rider.load < Rider.capacity)
                                 .values(load=Rider.load + 1))
            if r2.rowcount != 1:
                await s.rollback()
                await self._release_offers(rider_id, only_offer=offer_id)
                raise Conflict("Rider is at capacity", code="RIDER_AT_CAPACITY")
            r3 = await s.execute(update(Order).where(Order.id == offer.order_id, Order.rider_id.is_(None),
                                                     Order.status == OrderStatus.READY)
                                 .values(rider_id=rider_id, assigned_at=now, updated_at=now))
            if r3.rowcount != 1:
                raise Conflict("Order already assigned or no longer ready", code="ORDER_ALREADY_ASSIGNED")
            batch_id = await self._link_batch(s, rider_id, offer.order_id)
            s.add(OrderEvent(order_id=offer.order_id, type="rider.assigned",
                             data={"rider_id": rider_id, "offer_id": offer_id, "batch_id": batch_id}))
            await s.commit()
            o = await s.get(Order, offer.order_id, populate_existing=True)
            rider = await s.get(Rider, rider_id, populate_existing=True)
        if rider.load >= rider.capacity:
            await self._release_offers(rider_id)  # full: hand spare offers back to other riders now
        await self.events.emit(DomainEvent("order.rider_assigned", o.id, {"rider_id": rider_id, "batch_id": batch_id}))
        return {"offer_id": offer_id, "status": "accepted", "order": order_to_dict(o)}

    async def decline(self, p: Principal, rider_id: str, offer_id: str, reason: str | None = None) -> dict:
        """Rider says no: free the order for the next rider now instead of waiting for the 30s timeout."""
        if p.role not in (Role.RIDER, Role.ADMIN):
            raise Conflict("Only riders decline offers", code="ROLE_NOT_ALLOWED", status=403)
        ensure_self_or_admin(p, rider_id)
        async with self.db.session() as s:
            row = (await s.execute(update(Offer).where(Offer.id == offer_id, Offer.rider_id == rider_id, Offer.status == "pending")
                                   .values(status="declined").returning(Offer.order_id))).first()
            if not row:
                offer = await s.get(Offer, offer_id)
                if not offer or offer.rider_id != rider_id:
                    raise NotFound("Offer not found", code="OFFER_NOT_FOUND")
                raise Conflict("Offer is no longer pending", code=f"OFFER_{offer.status.upper()}")
            s.add(OrderEvent(order_id=row.order_id, type="offer.declined", data={"rider_id": rider_id, "reason": reason}))
            await s.commit()
        await self.queue.enqueue(row.order_id)  # declined riders rank last on the next attempt
        return {"offer_id": offer_id, "status": "declined", "order_id": row.order_id}

    async def _link_batch(self, s, rider_id: str, order_id: str) -> str | None:
        others = list(await s.scalars(select(Order).where(Order.rider_id == rider_id, Order.id != order_id,
                                                          Order.status == OrderStatus.READY)))
        if not others:
            return None
        me = await s.get(Order, order_id)
        if not self._batch_compatible(me, others[:1]):
            return None
        bid = others[0].batch_id or new_id()
        await s.execute(update(Order).where(Order.id.in_([order_id, others[0].id])).values(batch_id=bid))
        return bid

    async def _release_offers(self, rider_id: str, only_offer: str | None = None) -> None:
        """Parallel dispatchers may over-offer a rider; release extras instead of letting them sit for 30s."""
        q = update(Offer).where(Offer.rider_id == rider_id, Offer.status == "pending")
        if only_offer:
            q = q.where(Offer.id == only_offer)
        async with self.db.session() as s:
            rows = (await s.execute(q.values(status="released").returning(Offer.order_id))).all()
            await s.commit()
        for (oid,) in rows:
            await self.queue.enqueue(oid)

    # ---------- maintenance ----------
    async def expire_offers(self) -> list[str]:
        now = time.time()
        async with self.db.session() as s:
            rows = (await s.execute(update(Offer).where(Offer.status == "pending", Offer.expires_at <= now)
                                    .values(status="expired").returning(Offer.order_id, Offer.rider_id))).all()
            for oid, rid in rows:
                s.add(OrderEvent(order_id=oid, type="offer.expired", data={"rider_id": rid}))
            await s.commit()
        for oid, _ in rows:
            await self.queue.enqueue(oid)  # move on to the next rider immediately
        return [r[0] for r in rows]

    async def requeue_stuck(self) -> int:
        """Safety net: READY, unassigned, no live offer -> enqueue. Covers lost messages / restarts."""
        async with self.db.session() as s:
            ids = list(await s.scalars(select(Order.id).where(
                Order.status == OrderStatus.READY, Order.rider_id.is_(None),
                ~exists().where(and_(Offer.order_id == Order.id, Offer.status == "pending"))).limit(500)))
        n = 0
        for oid in ids:
            n += await self.queue.enqueue(oid, only_if_absent=True)  # never duplicate a queued/retrying job
        return n
