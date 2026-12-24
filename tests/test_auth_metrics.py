from tests.conftest import actors, auth


async def test_admin_token_and_user_creation(make_client):
    client = await make_client(admin_api_key="k" * 40)
    assert (await client.post("/api/auth/admin-token")).status_code == 401
    r = await client.post("/api/auth/admin-token", headers={"X-Admin-Key": "wrong"})
    assert r.status_code == 401 and r.json()["error"]["code"] == "INVALID_ADMIN_KEY"
    admin = (await client.post("/api/auth/admin-token", headers={"X-Admin-Key": "k" * 40})).json()
    r = await client.post("/api/admin/users", json={"role": "rider", "name": "Ravi", "capacity": 3,
                                                    "location": {"lat": 12.97, "lng": 77.59}}, headers=auth(admin["token"]))
    assert r.status_code == 201 and r.json()["capacity"] == 3
    rider = r.json()
    me = (await client.get("/api/auth/me", headers=auth(rider["token"]))).json()
    assert me == {"id": rider["id"], "role": "rider", "name": "Ravi"}
    assert (await client.post("/api/admin/users", json={"role": "admin", "name": "x"},
                              headers=auth(rider["token"]))).status_code == 403
    fresh = (await client.post("/api/auth/refresh", headers=auth(rider["token"]))).json()["token"]
    assert (await client.get("/api/auth/me", headers=auth(fresh))).status_code == 200


async def test_admin_token_disabled_without_key(client):
    assert (await client.post("/api/auth/admin-token", headers={"X-Admin-Key": "x"})).status_code == 404


async def test_metrics_exposition(client):
    a = await actors(client)
    await client.get("/api/orders/nope", headers=auth(a["customers"][0]["token"]))
    body = (await client.get("/metrics")).text
    assert 'http_requests_total{method="GET",route="/api/orders/{order_id}",status="4xx"} 1' in body
    assert "dispatch_queue_depth" in body and "riders_online 1" in body
    assert "http_request_duration_seconds_bucket" in body


async def test_demo_runs_full_delivery(client):
    import asyncio
    import app.api.demo as demo
    demo.DEMO_SPEED_KMH = 2000.0  # finish fast in tests
    r = await client.post("/api/eval/demo")
    assert r.status_code == 200
    d = r.json()
    page = await client.get("/demo")
    assert page.status_code == 200 and "EventSource" in page.text
    for _ in range(120):
        o = (await client.get(f"/api/orders/{d['order_id']}", headers=auth(d["customer_token"]))).json()
        if o["status"] == "DELIVERED":
            break
        await asyncio.sleep(0.25)
    assert o["status"] == "DELIVERED" and o["payment_status"] == "PAID" and o["rider_id"]
