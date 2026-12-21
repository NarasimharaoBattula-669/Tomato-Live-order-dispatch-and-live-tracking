"""Order state machine — pure domain logic, no I/O.

PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED
Any non-terminal state -> CANCELLED, subject to role rules below.
Payment gates ACCEPTED: a restaurant cannot accept an unpaid order.
"""
from dataclasses import dataclass
from enum import StrEnum

from app.core.security import Role


class OrderStatus(StrEnum):
    PLACED = "PLACED"
    ACCEPTED = "ACCEPTED"
    READY = "READY"
    PICKED_UP = "PICKED_UP"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class PaymentStatus(StrEnum):
    PENDING = "PENDING"
    PAID = "PAID"


TERMINAL = {OrderStatus.DELIVERED, OrderStatus.CANCELLED}
S, R = OrderStatus, Role

# (from, to) -> roles allowed to perform it (admin is always allowed)
TRANSITIONS: dict[tuple[OrderStatus, OrderStatus], frozenset[Role]] = {
    (S.PLACED, S.ACCEPTED): frozenset({R.RESTAURANT}),
    (S.ACCEPTED, S.READY): frozenset({R.RESTAURANT}),
    (S.READY, S.PICKED_UP): frozenset({R.RIDER}),
    (S.PICKED_UP, S.DELIVERED): frozenset({R.RIDER}),
    # cancellation rules
    (S.PLACED, S.CANCELLED): frozenset({R.CUSTOMER, R.RESTAURANT}),
    (S.ACCEPTED, S.CANCELLED): frozenset({R.RESTAURANT}),
    (S.READY, S.CANCELLED): frozenset(),       # admin only: food is cooked
    (S.PICKED_UP, S.CANCELLED): frozenset(),   # admin only: food is on the road
}


@dataclass(frozen=True)
class TransitionCheck:
    ok: bool
    code: str = ""
    message: str = ""


def check_transition(
    current: OrderStatus,
    target: OrderStatus,
    role: Role,
    *,
    paid: bool,
    rider_assigned_to_actor: bool,
    actor_owns_order: bool,
) -> TransitionCheck:
    if current in TERMINAL:
        return TransitionCheck(False, "ILLEGAL_TRANSITION", f"Order is already {current}")
    allowed = TRANSITIONS.get((current, target))
    if allowed is None:
        return TransitionCheck(False, "ILLEGAL_TRANSITION", f"Cannot move from {current} to {target}")
    if role != Role.ADMIN:
        if role not in allowed:
            return TransitionCheck(False, "ROLE_NOT_ALLOWED", f"{role} cannot move {current} -> {target}")
        if not actor_owns_order:
            return TransitionCheck(False, "FORBIDDEN", "Order does not belong to you")
        if role == Role.RIDER and not rider_assigned_to_actor:
            return TransitionCheck(False, "RIDER_NOT_ASSIGNED", "Order is not assigned to you")
    if target == S.ACCEPTED and not paid:
        return TransitionCheck(False, "PAYMENT_REQUIRED", "Order cannot be accepted before payment succeeds")
    if target == S.PICKED_UP and not rider_assigned_to_actor and role != Role.ADMIN:
        return TransitionCheck(False, "RIDER_NOT_ASSIGNED", "No rider assigned")
    return TransitionCheck(True)
