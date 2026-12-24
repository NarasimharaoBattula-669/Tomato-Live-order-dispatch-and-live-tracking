import pytest

from app.core.security import Role
from app.domain.order_state import OrderStatus as S, check_transition
from tests.conftest import actors, auth, pay, place, to_ready


def chk(cur, to, role, paid=True, rider=True, owns=True):
    return check_transition(cur, to, role, paid=paid, rider_assigned_to_actor=rider, actor_owns_order=owns)


@pytest.mark.parametrize("cur,to,role", [
    (S.PLACED, S.ACCEPTED, Role.RESTAURANT), (S.ACCEPTED, S.READY, Role.RESTAURANT),
    (S.READY, S.PICKED_UP, Role.RIDER), (S.PICKED_UP, S.DELIVERED, Role.RIDER),
    (S.PLACED, S.CANCELLED, Role.CUSTOMER), (S.ACCEPTED, S.CANCELLED, Role.RESTAURANT),
    (S.PICKED_UP, S.CANCELLED, Role.ADMIN),
])
def test_legal(cur, to, role):
    assert chk(cur, to, role).ok


@pytest.mark.parametrize("cur,to,role,code", [
    (S.PLACED, S.DELIVERED, Role.ADMIN, "ILLEGAL_TRANSITION"),
    (S.PLACED, S.READY, Role.RESTAURANT, "ILLEGAL_TRANSITION"),
    (S.DELIVERED, S.CANCELLED, Role.ADMIN, "ILLEGAL_TRANSITION"),
    (S.CANCELLED, S.PLACED, Role.ADMIN, "ILLEGAL_TRANSITION"),
    (S.ACCEPTED, S.CANCELLED, Role.CUSTOMER, "ROLE_NOT_ALLOWED"),
    (S.READY, S.CANCELLED, Role.RESTAURANT, "ROLE_NOT_ALLOWED"),
    (S.PLACED, S.ACCEPTED, Role.CUSTOMER, "ROLE_NOT_ALLOWED"),
])
def test_illegal(cur, to, role, code):
    r = chk(cur, to, role)
    assert not r.ok and r.code == code


def test_payment_gates_accept():
    assert chk(S.PLACED, S.ACCEPTED, Role.RESTAURANT, paid=False).code == "PAYMENT_REQUIRED"


async def test_api_rejects_illegal_and_unpaid(client):
    a = await actors(client)
    cust, rest = a["customers"][0], a["restaurants"][0]
    o = await place(client, cust, rest)
    assert o["status"] == "PLACED" and o["total"] == 300.0
    r = await client.post(f"/api/orders/{o['id']}/status", json={"status": "ACCEPTED"}, headers=auth(rest["token"]))
    assert r.status_code == 409 and r.json()["error"]["code"] == "PAYMENT_REQUIRED"
    r = await client.post(f"/api/orders/{o['id']}/status", json={"status": "DELIVERED"}, headers=auth(rest["token"]))
    assert r.status_code == 409 and r.json()["error"]["code"] == "ILLEGAL_TRANSITION"
    r = await client.post(f"/api/orders/{o['id']}/status", json={"status": "BOGUS"}, headers=auth(rest["token"]))
    assert r.status_code == 422 and r.json()["error"]["code"] == "VALIDATION_ERROR"
    await pay(client, o)
    r = await client.post(f"/api/orders/{o['id']}/status", json={"status": "ACCEPTED"}, headers=auth(rest["token"]))
    assert r.status_code == 200 and r.json()["status"] == "ACCEPTED"
    r = await client.post(f"/api/orders/{o['id']}/status", json={"status": "CANCELLED"}, headers=auth(cust["token"]))
    assert r.status_code == 403


async def test_other_customer_cannot_see_order(client):
    a = await actors(client, customers=2)
    o = await place(client, a["customers"][0], a["restaurants"][0])
    r = await client.get(f"/api/orders/{o['id']}", headers=auth(a["customers"][1]["token"]))
    assert r.status_code == 404
    r = await client.get(f"/api/orders/{o['id']}")
    assert r.status_code == 401 and r.json()["error"]["code"] == "UNAUTHORIZED"


async def test_rider_cannot_pick_up_unassigned(client):
    a = await actors(client, riders=1)
    o = await to_ready(client, a["customers"][0], a["restaurants"][0])
    r = await client.post(f"/api/orders/{o['id']}/status", json={"status": "PICKED_UP"}, headers=auth(a["riders"][0]["token"]))
    assert r.status_code in (403, 404)
