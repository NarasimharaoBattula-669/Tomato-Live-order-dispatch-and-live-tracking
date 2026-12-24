"""AI support: answers 'where is my order?' / 'why is it late?' strictly from tool results.

Grounding guarantees:
  * The model only sees data returned by tools (get_order, get_tracking, get_timeline, classify_delay).
  * Tools are scoped to the asking customer's own orders.
  * The response always carries the authoritative `status` from the DB; if the model's text mentions a
    different status keyword, we discard it and fall back to the deterministic answer.
  * With no LLM key configured the deterministic composer answers — same tools, same facts.
"""
import json
import logging
import re
import time

import httpx
from sqlalchemy import select

from app.config import Settings
from app.core.errors import NotFound
from app.core.security import Principal, Role
from app.db.models import Database, Offer, Order
from app.domain.order_state import OrderStatus
from app.ports.interfaces import LocationStore
from app.services.orders import OrderService, order_to_dict
from app.services.tracking import TrackingService

log = logging.getLogger("tomato.support")

ACTIVE = [OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.READY, OrderStatus.PICKED_UP]

# Delay taxonomy for ops
DELAY_REASONS = {
    "payment_pending": "Payment has not been confirmed yet",
    "restaurant_not_accepted": "Restaurant has not accepted the order yet",
    "prep_overrun": "Restaurant is taking longer than usual to prepare the food",
    "no_rider_available": "No rider has accepted the order yet",
    "rider_offline": "The assigned rider's location signal was lost",
    "rider_stalled": "The rider has not moved for a while",
    "long_distance": "The rider is far from you",
    "on_track": "No delay — the order is on track",
}


class SupportService:
    def __init__(self, db: Database, orders: OrderService, tracking: TrackingService, loc: LocationStore, settings: Settings):
        self.db, self.orders, self.tracking, self.loc, self.cfg = db, orders, tracking, loc, settings

    # ---------------- tools ----------------
    async def tool_get_order(self, p: Principal, order_id: str) -> dict:
        o = await self.orders.get(p, order_id)
        d = order_to_dict(o)
        return {k: d[k] for k in ("id", "status", "payment_status", "total", "rider_id", "promised_by", "timeline", "created_at")}

    async def tool_get_tracking(self, p: Principal, order_id: str) -> dict:
        return await self.tracking.snapshot(await self.orders.get(p, order_id))

    async def tool_get_timeline(self, p: Principal, order_id: str) -> list[dict]:
        await self.orders.get(p, order_id)
        return await self.orders.timeline(order_id)

    async def tool_classify_delay(self, p: Principal, order_id: str) -> dict:
        return await self.classify(await self.orders.get(p, order_id))

    async def classify(self, o: Order) -> dict:
        now = time.time()
        st = OrderStatus(o.status)
        late_by = max(0, int(now - o.promised_by)) if o.promised_by and st not in (OrderStatus.DELIVERED, OrderStatus.CANCELLED) else 0
        reason, evidence = "on_track", {}
        if st == OrderStatus.PLACED and o.payment_status != "PAID":
            reason, evidence = ("payment_pending", {"waiting_s": int(now - o.created_at)}) if now - o.created_at > 120 else (reason, evidence)
        elif st == OrderStatus.PLACED and o.paid_at and now - o.paid_at > 180:
            reason, evidence = "restaurant_not_accepted", {"since_paid_s": int(now - o.paid_at)}
        elif st == OrderStatus.ACCEPTED and o.accepted_at and now - o.accepted_at > 20 * 60:
            reason, evidence = "prep_overrun", {"prep_s": int(now - o.accepted_at)}
        elif st == OrderStatus.READY and not o.rider_id and o.ready_at and now - o.ready_at > 60:
            async with self.db.session() as s:
                n = len(list(await s.scalars(select(Offer.id).where(Offer.order_id == o.id, Offer.status == "expired"))))
            reason, evidence = "no_rider_available", {"waiting_s": int(now - o.ready_at), "offers_timed_out": n}
        elif o.rider_id and st in (OrderStatus.READY, OrderStatus.PICKED_UP):
            pos = await self.loc.get(o.rider_id)
            snap = await self.tracking.snapshot(o)
            if not pos or now - pos.ts > self.cfg.rider_offline_seconds:
                reason, evidence = "rider_offline", {"last_ping_s_ago": int(now - pos.ts) if pos else None}
            elif pos.speed_kmh is not None and pos.speed_kmh < 2 and now - (o.assigned_at or now) > 180:
                reason, evidence = "rider_stalled", {"speed_kmh": pos.speed_kmh}
            elif (snap["eta_seconds"] or 0) > 25 * 60:
                reason, evidence = "long_distance", {"eta_s": snap["eta_seconds"]}
        return {"order_id": o.id, "status": o.status, "late": late_by > 0, "late_by_s": late_by,
                "reason": reason, "description": DELAY_REASONS[reason], "evidence": evidence}

    async def ops_delays(self) -> list[dict]:
        async with self.db.session() as s:
            active = list(await s.scalars(select(Order).where(Order.status.in_(ACTIVE)).limit(1000)))
        out = [await self.classify(o) for o in active]
        return [d for d in out if d["reason"] != "on_track" or d["late"]]

    # ---------------- answering ----------------
    async def ask(self, p: Principal, question: str, order_id: str | None) -> dict:
        order_id = order_id or await self._latest_order(p)
        calls: list[dict] = []

        async def run(name: str, fn, *a):
            res = await fn(p, *a)
            calls.append({"tool": name, "args": {"order_id": a[0]}, "result": res})
            return res

        order = await run("get_order", self.tool_get_order, order_id)
        answer = None
        if self.cfg.anthropic_api_key:
            try:
                answer = await self._llm_answer(p, question, order_id, calls, run)
            except Exception as e:  # never fail the user because the LLM did
                log.warning("LLM failed, using deterministic answer: %r", e)
        if answer is None or not self._consistent(answer, order["status"]):
            track = await run("get_tracking", self.tool_get_tracking, order_id)
            delay = await run("classify_delay", self.tool_classify_delay, order_id)
            answer = self._compose(question, order, track, delay)
            source = "deterministic"
        else:
            source = "llm"
            answer = re.sub(r"\[([A-Z_]+)\]", lambda m: m.group(1).replace("_", " ").lower(), answer)
        delay = next((c["result"] for c in calls if c["tool"] == "classify_delay"), None) or await self.tool_classify_delay(p, order_id)
        return {"order_id": order_id, "status": order["status"], "answer": answer, "delay": delay,
                "source": source, "tool_calls": [{"tool": c["tool"], "args": c["args"]} for c in calls]}

    async def _latest_order(self, p: Principal) -> str:
        if p.role != Role.CUSTOMER:
            raise NotFound("order_id is required", code="ORDER_ID_REQUIRED")
        async with self.db.session() as s:
            oid = await s.scalar(select(Order.id).where(Order.customer_id == p.id).order_by(Order.created_at.desc()).limit(1))
        if not oid:
            raise NotFound("You have no orders", code="NO_ORDERS")
        return oid

    @staticmethod
    def _consistent(text: str, status: str) -> bool:
        """Reject answers that name a status other than the real one."""
        words = {"PLACED": "placed", "ACCEPTED": "accepted", "READY": "ready", "PICKED_UP": "picked up",
                 "DELIVERED": "delivered", "CANCELLED": "cancelled"}
        claims = {s for s in words if f"[{s}]" in text}
        if claims and claims != {status}:
            return False
        low = text.lower()
        if status != "DELIVERED" and re.search(r"\b(has|was) been delivered\b|\bwas delivered\b", low):
            return False
        if status != "CANCELLED" and re.search(r"\b(has been|was) cancel+ed\b", low):
            return False
        return True

    @staticmethod
    def _compose(question: str, order: dict, track: dict, delay: dict) -> str:
        st = order["status"]
        mins = lambda s: max(1, round(s / 60)) if s else None  # noqa: E731
        eta = mins(track.get("eta_seconds"))
        base = {
            "PLACED": "Your order has been placed" + (" and we're waiting for payment confirmation." if order["payment_status"] != "PAID"
                                                       else " and paid; the restaurant will accept it shortly."),
            "ACCEPTED": "The restaurant has accepted your order and is preparing it.",
            "READY": "Your food is ready" + (" and your rider is heading to the restaurant." if order["rider_id"] else " and we're assigning a rider."),
            "PICKED_UP": "Your rider has picked up your order and is on the way.",
            "DELIVERED": "Your order has been delivered.",
            "CANCELLED": "Your order was cancelled.",
        }[st]
        parts = [base]
        if eta and st not in ("DELIVERED", "CANCELLED"):
            parts.append(f"Estimated arrival in about {eta} min.")
        q = question.lower()
        if delay["reason"] != "on_track" or "late" in q or "delay" in q or "why" in q:
            if delay["reason"] == "on_track":
                parts.append("It isn't delayed right now — it's on track." if not delay["late"] else
                             f"It's running about {mins(delay['late_by_s'])} min behind the promised time.")
            else:
                parts.append(f"Reason for the delay: {delay['description'].lower()}.")
        return " ".join(parts)

    async def _llm_answer(self, p, question, order_id, calls, run) -> str | None:
        tools = [
            {"name": n, "description": d, "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}}
            for n, d in [("get_tracking", "Live rider position, status and ETA for the order"),
                         ("get_timeline", "Chronological events for the order"),
                         ("classify_delay", "Delay reason classification for the order")]
        ]
        fns = {"get_tracking": self.tool_get_tracking, "get_timeline": self.tool_get_timeline, "classify_delay": self.tool_classify_delay}
        system = ("You are Tomato's delivery support assistant. Answer ONLY from tool results. Never guess or invent an order "
                  "status, rider location or time. Call tools before answering. When you state the order status, write the exact "
                  "status code in square brackets, e.g. [PICKED_UP]. Reply in 1-3 short friendly sentences, ETA in minutes.")
        messages = [{"role": "user", "content": f"Order id: {order_id}\nKnown order record: {json.dumps(calls[0]['result'], default=str)}\n\nCustomer question: {question}"}]
        async with httpx.AsyncClient(timeout=15) as client:
            for _ in range(4):
                r = await client.post("https://api.anthropic.com/v1/messages", headers={
                    "x-api-key": self.cfg.anthropic_api_key, "anthropic-version": "2023-06-01"},
                    json={"model": self.cfg.llm_model, "max_tokens": 400, "system": system, "tools": tools, "messages": messages})
                r.raise_for_status()
                msg = r.json()
                messages.append({"role": "assistant", "content": msg["content"]})
                uses = [b for b in msg["content"] if b["type"] == "tool_use"]
                if not uses:
                    return "".join(b.get("text", "") for b in msg["content"]).strip() or None
                results = []
                for u in uses:
                    res = await run(u["name"], fns[u["name"]], order_id)  # always the scoped order id
                    results.append({"type": "tool_result", "tool_use_id": u["id"], "content": json.dumps(res, default=str)})
                messages.append({"role": "user", "content": results})
        return None
