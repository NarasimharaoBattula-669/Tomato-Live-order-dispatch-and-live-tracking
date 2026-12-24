import asyncio
import time
import uuid

from tests.conftest import actors, auth, place, signed


async def test_idempotent_create(client):
    a = await actors(client)
    cust, rest = a["customers"][0], a["restaurants"][0]
    body = {"restaurant_id": rest["id"], "items": [{"name": "dosa", "qty": 2, "price": 80}]}
    h = {**auth(cust["token"]), "Idempotency-Key": "k-1"}
    r1 = await client.post("/api/orders", json=body, headers=h)
    r2 = await client.post("/api/orders", json=body, headers=h)
    assert r1.status_code == r2.status_code == 201
    assert r1.json()["id"] == r2.json()["id"] and r1.json()["total"] == 160.0
    assert r2.headers.get("Idempotent-Replayed") == "true"
    r3 = await client.post("/api/orders", json={**body, "items": [{"name": "dosa", "qty": 3, "price": 80}]}, headers=h)
    assert r3.status_code == 422 and r3.json()["error"]["code"] == "IDEMPOTENCY_KEY_MISMATCH"
    r4 = await client.post("/api/orders", json=body, headers=auth(cust["token"]))
    assert r4.status_code == 422


async def test_concurrent_same_key_creates_one_order(client):
    a = await actors(client)
    cust, rest = a["customers"][0], a["restaurants"][0]
    body = {"restaurant_id": rest["id"], "total": 99}
    h = {**auth(cust["token"]), "Idempotency-Key": "race-key"}
    rs = await asyncio.gather(*(client.post("/api/orders", json=body, headers=h) for _ in range(20)))
    assert all(r.status_code == 201 for r in rs), [r.text for r in rs if r.status_code != 201]
    assert len({r.json()["id"] for r in rs}) == 1


async def test_webhook_security(client):
    a = await actors(client)
    o = await place(client, a["customers"][0], a["restaurants"][0], total=250)
    evt = {"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 250}}

    raw, h = signed(evt, secret="whsec_wrong")
    r = await client.post("/api/payments/webhook", content=raw, headers=h)
    assert r.status_code == 401 and r.json()["error"]["code"] == "SIGNATURE_INVALID"

    raw, h = signed(evt)
    tampered = raw.replace(b"250", b"1")
    r = await client.post("/api/payments/webhook", content=tampered, headers=h)
    assert r.status_code == 401

    raw, h = signed(evt, t=int(time.time()) - 3600)
    r = await client.post("/api/payments/webhook", content=raw, headers=h)
    assert r.status_code == 401 and r.json()["error"]["code"] == "SIGNATURE_EXPIRED"

    r = await client.post("/api/payments/webhook", content=raw)
    assert r.status_code == 401 and r.json()["error"]["code"] == "SIGNATURE_MISSING"

    raw, h = signed(evt)
    r = await client.post("/api/payments/webhook", content=raw, headers=h)
    assert r.status_code == 200 and r.json()["applied"] is True
    r = await client.post("/api/payments/webhook", content=raw, headers=h)  # exact replay
    assert r.status_code == 200 and r.json()["duplicate"] is True

    got = (await client.get(f"/api/orders/{o['id']}", headers=auth(a["customers"][0]["token"]))).json()
    assert got["payment_status"] == "PAID"
    events = (await client.get(f"/api/orders/{o['id']}/events", headers=auth(a["customers"][0]["token"]))).json()["events"]
    assert sum(e["type"] == "payment.succeeded" for e in events) == 1


async def test_webhook_amount_mismatch(client):
    a = await actors(client)
    o = await place(client, a["customers"][0], a["restaurants"][0], total=250)
    raw, h = signed({"id": uuid.uuid4().hex, "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 1}})
    r = await client.post("/api/payments/webhook", content=raw, headers=h)
    assert r.status_code == 422 and r.json()["error"]["code"] == "AMOUNT_MISMATCH"


async def test_concurrent_replays_apply_once(client):
    a = await actors(client)
    o = await place(client, a["customers"][0], a["restaurants"][0], total=250)
    raw, h = signed({"id": "evt_same", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 250}})
    rs = await asyncio.gather(*(client.post("/api/payments/webhook", content=raw, headers=h) for _ in range(15)))
    assert all(r.status_code == 200 for r in rs)
    assert sum(1 for r in rs if r.json().get("applied")) == 1


async def test_lenient_order_shapes(client):
    a = await actors(client)
    cust, rest = a["customers"][0], a["restaurants"][0]
    shapes = [
        ({"restaurant_id": rest["id"], "items": [{"item_id": "pz", "quantity": 2, "unit_price": 150}]}, 300.0),
        ({"restaurantId": rest["id"], "items": [{"name": "dosa", "qty": 3}]}, 300.0),     # no price -> default 100
        ({"restaurant_id": rest["id"]}, 100.0),                                           # nothing -> one default item
        ({"restaurant_id": rest["id"], "amount": 499, "delivery_location": {"latitude": 12.98, "longitude": 77.6}}, 499.0),
        ({"restaurant_id": rest["id"], "total": 250, "lat": 12.98, "lng": 77.6}, 250.0),
        ({"restaurant_id": rest["id"], "items": ["burger", "fries"]}, 200.0),
    ]
    for body, total in shapes:
        r = await client.post("/api/orders", json=body, headers={**auth(cust["token"]), "Idempotency-Key": uuid.uuid4().hex})
        assert r.status_code == 201, (body, r.text)
        assert r.json()["total"] == total and r.json()["status"] == "PLACED"
    r = await client.post("/api/orders", json={"items": []}, headers={**auth(cust["token"]), "Idempotency-Key": "x"})
    assert r.status_code == 422 and r.json()["error"]["code"] == "VALIDATION_ERROR"


async def test_payment_for_cancelled_order_not_applied(client):
    a = await actors(client)
    cust = a["customers"][0]
    o = await place(client, cust, a["restaurants"][0], total=120)
    r = await client.post(f"/api/orders/{o['id']}/status", json={"status": "CANCELLED"}, headers=auth(cust["token"]))
    assert r.status_code == 200
    raw, h = signed({"id": uuid.uuid4().hex, "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 120}})
    r = await client.post("/api/payments/webhook", content=raw, headers=h)
    assert r.status_code == 200 and r.json()["applied"] is False and r.json()["reason"] == "order_cancelled"
    got = (await client.get(f"/api/orders/{o['id']}", headers=auth(cust["token"]))).json()
    assert got["status"] == "CANCELLED" and got["payment_status"] == "PENDING"
