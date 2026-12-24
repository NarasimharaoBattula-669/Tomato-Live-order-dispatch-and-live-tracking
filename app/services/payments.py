"""Mock payment provider webhook: signature verification, replay protection, idempotent processing."""
import hashlib
import hmac
import json
import time
from decimal import Decimal

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError

from app.core.errors import AppError, Unauthorized
from app.db.models import Database, Order, OrderEvent, PaymentEvent
from app.domain.events import DomainEvent, EventDispatcher
from app.domain.order_state import PaymentStatus


def sign(secret: str, t: int, raw: bytes) -> str:
    return hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()


def verify_signature(secret: str, header: str | None, raw: bytes, tolerance_s: int, now: float | None = None) -> None:
    if not header:
        raise Unauthorized("Missing X-Signature", code="SIGNATURE_MISSING")
    parts: dict[str, list[str]] = {}
    for kv in header.split(","):
        k, _, v = kv.strip().partition("=")
        parts.setdefault(k, []).append(v)
    try:
        t = int(parts["t"][0])
    except (KeyError, ValueError, IndexError):
        raise Unauthorized("Malformed X-Signature", code="SIGNATURE_MALFORMED")
    now = time.time() if now is None else now
    if abs(now - t) > tolerance_s:
        raise Unauthorized("Signature timestamp outside tolerance", code="SIGNATURE_EXPIRED")
    expected = sign(secret, t, raw)
    if not any(hmac.compare_digest(expected, v) for v in parts.get("v1", [])):
        raise Unauthorized("Invalid signature", code="SIGNATURE_INVALID")


class PaymentService:
    def __init__(self, db: Database, events: EventDispatcher, secret: str, tolerance_s: int):
        self.db, self.events, self.secret, self.tolerance = db, events, secret, tolerance_s

    async def handle_webhook(self, raw: bytes, signature: str | None) -> dict:
        verify_signature(self.secret, signature, raw, self.tolerance)
        try:
            evt = json.loads(raw)
            evt_id, evt_type, data = evt["id"], evt["type"], evt.get("data") or {}
        except (ValueError, KeyError, TypeError):
            raise AppError("Malformed event body", code="BAD_EVENT")
        order_id, amount = data.get("order_id"), data.get("amount")

        async with self.db.session() as s:
            # The event-id PK is the idempotency guard: a replayed event can't be inserted twice.
            s.add(PaymentEvent(id=evt_id, type=evt_type, order_id=order_id,
                               amount=Decimal(str(amount)) if amount is not None else None, outcome="pending"))
            try:
                await s.flush()
            except IntegrityError:
                await s.rollback()
                return {"received": True, "duplicate": True}

            if evt_type != "payment.succeeded":
                await self._finish(s, evt_id, "ignored")
                return {"received": True, "ignored": evt_type}

            o = await s.get(Order, order_id) if order_id else None
            if not o:
                await self._finish(s, evt_id, "unknown_order")
                raise AppError("Unknown order", code="UNKNOWN_ORDER", status=404)
            if o.status == "CANCELLED":
                s.add(OrderEvent(order_id=order_id, type="payment.refund_required",
                                 data={"event_id": evt_id, "amount": amount}))
                await self._finish(s, evt_id, "order_cancelled")
                return {"received": True, "applied": False, "reason": "order_cancelled", "refund_required": True}
            if amount is None or Decimal(str(amount)).quantize(Decimal("0.01")) != Decimal(o.total).quantize(Decimal("0.01")):
                await self._finish(s, evt_id, "amount_mismatch")
                raise AppError("Amount does not match order total", code="AMOUNT_MISMATCH", status=422,
                               details={"expected": float(o.total), "got": amount})
            now = time.time()
            res = await s.execute(update(Order).where(Order.id == order_id, Order.payment_status == PaymentStatus.PENDING)
                                  .values(payment_status=PaymentStatus.PAID, paid_at=now, updated_at=now))
            if res.rowcount == 1:
                s.add(OrderEvent(order_id=order_id, type="payment.succeeded", data={"event_id": evt_id, "amount": amount}))
            await self._finish(s, evt_id, "applied" if res.rowcount else "already_paid")
            applied = res.rowcount == 1
        if applied:
            await self.events.emit(DomainEvent("order.paid", order_id, {"amount": amount}))
        return {"received": True, "applied": applied}

    @staticmethod
    async def _finish(s, evt_id: str, outcome: str) -> None:
        await s.execute(update(PaymentEvent).where(PaymentEvent.id == evt_id).values(outcome=outcome))
        await s.commit()
