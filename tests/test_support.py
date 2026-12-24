from tests.conftest import actors, auth, place, to_ready


async def test_support_grounded_answers(client):
    a = await actors(client)
    cust = a["customers"][0]
    o = await place(client, cust, a["restaurants"][0])
    r = await client.post("/api/support/ask", json={"question": "where is my order?"}, headers=auth(cust["token"]))
    assert r.status_code == 200
    body = r.json()
    assert body["order_id"] == o["id"] and body["status"] == "PLACED"
    assert "payment" in body["answer"].lower()
    assert body["tool_calls"][0]["tool"] == "get_order"

    o2 = await to_ready(client, cust, a["restaurants"][0])
    r = await client.post("/api/support/ask", json={"question": "why is it late?", "order_id": o2["id"]}, headers=auth(cust["token"]))
    b = r.json()
    assert b["status"] == "READY" and b["delay"]["reason"] in ("on_track", "no_rider_available")


async def test_support_cannot_read_others_order(client):
    a = await actors(client, customers=2)
    o = await place(client, a["customers"][0], a["restaurants"][0])
    r = await client.post("/api/support/ask", json={"question": "where?", "order_id": o["id"]}, headers=auth(a["customers"][1]["token"]))
    assert r.status_code == 404


async def test_ops_delays_admin_only(client):
    a = await actors(client)
    r = await client.get("/api/ops/delays", headers=auth(a["customers"][0]["token"]))
    assert r.status_code == 403
    r = await client.get("/api/ops/delays", headers=auth(a["admins"][0]["token"]))
    assert r.status_code == 200 and "delays" in r.json()
