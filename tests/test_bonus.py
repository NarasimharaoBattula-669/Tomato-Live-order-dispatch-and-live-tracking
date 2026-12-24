"""Bonus features: batching, surge-aware radius, rate limiting."""
from tests.conftest import CENTER, actors, auth, to_ready
from tests.test_dispatch import wait_offer


async def ping(client, rider, km_north):
    r = await client.post(f"/api/riders/{rider['id']}/location",
                          json={"lat": CENTER["lat"] + km_north / 111.2, "lng": CENTER["lng"]}, headers=auth(rider["token"]))
    assert r.status_code == 200, r.text


async def accept(client, rider, offer):
    r = await client.post(f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept", headers=auth(rider["token"]))
    assert r.status_code == 200, r.text
    return r.json()["order"]


async def test_second_order_is_batched_to_the_loaded_rider(client):
    a = await actors(client, riders=2, spread_km=0.0)
    loaded, idle = a["riders"]
    cust, rest = a["customers"][0], a["restaurants"][0]
    await ping(client, loaded, 0.1)
    await ping(client, idle, 0.3)
    await to_ready(client, cust, rest)
    first = await accept(client, loaded, (await wait_offer(client, loaded))[0])
    await ping(client, loaded, 0.5)  # now farther away than the idle rider
    await to_ready(client, cust, rest)
    second = await accept(client, loaded, (await wait_offer(client, loaded))[0])
    first = (await client.get(f"/api/orders/{first['id']}", headers=auth(cust["token"]))).json()
    assert second["batch_id"] and second["batch_id"] == first["batch_id"]


async def test_surge_widens_the_search_radius(client):
    a = await actors(client, riders=1, spread_km=0.0)
    rider, cust, rest = a["riders"][0], a["customers"][0], a["restaurants"][0]
    await ping(client, rider, 7)  # outside the normal 5 km, inside the surge 10 km
    await to_ready(client, cust, rest)
    assert not await wait_offer(client, rider, timeout=2)
    await to_ready(client, cust, rest)  # 2 waiting orders, 1 rider online -> surge
    assert await wait_offer(client, rider, timeout=6)


async def test_rate_limit_applies_but_exempts_rider_polling(make_client):
    client = await make_client(rate_limit_per_minute=5)
    a = await actors(client)
    cust, rider = a["customers"][0], a["riders"][0]
    # 12 calls exceed a limit of 5 even if a minute boundary falls in between
    rs = [await client.get("/api/auth/me", headers=auth(cust["token"])) for _ in range(12)]
    blocked = [r for r in rs if r.status_code == 429]
    assert blocked and blocked[0].json()["error"]["code"] == "RATE_LIMITED"
    for _ in range(12):
        r = await client.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"]))
        assert r.status_code == 200
