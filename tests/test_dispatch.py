"""Dispatch correctness and races (G1)."""
import asyncio
import json
import random

from sqlalchemy import func, select

from app.db.models import Order, Rider
from tests.conftest import CENTER, actors, auth, to_ready


async def wait_offer(client, rider, timeout=8.0):
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        offers = (await client.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"]))).json()["offers"]
        if offers:
            return offers
        await asyncio.sleep(0.1)
    return []


async def test_full_flow_and_tracking(client):
    a = await actors(client, riders=1, spread_km=0.5)
    cust, rest, rider = a["customers"][0], a["restaurants"][0], a["riders"][0]
    await client.post(f"/api/riders/{rider['id']}/location", json=CENTER, headers=auth(rider["token"]))
    o = await to_ready(client, cust, rest)
    offers = await wait_offer(client, rider)
    assert offers and offers[0]["order_id"] == o["id"] and set(offers[0]) >= {"offer_id", "order_id"}

    r = await client.post(f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept", headers=auth(rider["token"]))
    assert r.status_code == 200, r.text
    assert r.json()["order"]["rider_id"] == rider["id"]
    r = await client.post(f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept", headers=auth(rider["token"]))
    assert r.status_code == 409

    events: list[tuple[str, dict]] = []

    async def listen():
        async with client.stream("GET", f"/api/orders/{o['id']}/track", headers=auth(cust["token"])) as resp:
            assert resp.status_code == 200
            ev = None
            async for line in resp.aiter_lines():
                if line.startswith("event:"):
                    ev = line[6:].strip()
                elif line.startswith("data:"):
                    events.append((ev, json.loads(line[5:])))
                    if events[-1][1].get("status") == "DELIVERED":
                        return

    task = asyncio.create_task(listen())
    await asyncio.sleep(0.3)
    lat, lng = CENTER["lat"], CENTER["lng"]
    for i in range(3):
        lat += 0.001
        await client.post(f"/api/riders/{rider['id']}/location", json={"lat": lat, "lng": lng}, headers=auth(rider["token"]))
        await asyncio.sleep(0.05)
    for st in ("PICKED_UP", "DELIVERED"):
        r = await client.post(f"/api/orders/{o['id']}/status", json={"status": st}, headers=auth(rider["token"]))
        assert r.status_code == 200, r.text
    await asyncio.wait_for(task, 5)

    types = [e for e, _ in events]
    assert types[0] == "snapshot"
    assert "location" in types and types[-1] == "order.status_changed"
    loc = next(d for e, d in events if e == "location")
    assert loc["rider"]["lat"] > CENTER["lat"] and loc["eta_seconds"] > 0
    assert events[-1][1]["eta_seconds"] == 0

    async with client.app.state.container.db.session() as s:
        assert (await s.get(Rider, rider["id"])).load == 0


async def test_single_offer_accepted_concurrently_once(client):
    a = await actors(client, riders=1)
    rider = a["riders"][0]
    await to_ready(client, a["customers"][0], a["restaurants"][0])
    offers = await wait_offer(client, rider)
    url = f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept"
    rs = await asyncio.gather(*(client.post(url, headers=auth(rider["token"])) for _ in range(25)))
    assert sorted(r.status_code for r in rs).count(200) == 1


async def test_offer_timeout_moves_to_next_rider(make_client):
    client = await make_client(offer_ttl_seconds=1.0)
    a = await actors(client, riders=2, spread_km=0.0)
    r1, r2 = a["riders"]
    await client.post(f"/api/riders/{r1['id']}/location", json=CENTER, headers=auth(r1["token"]))
    await client.post(f"/api/riders/{r2['id']}/location", json={"lat": CENTER["lat"] + 0.01, "lng": CENTER["lng"]},
                      headers=auth(r2["token"]))
    o = await to_ready(client, a["customers"][0], a["restaurants"][0])
    first = await wait_offer(client, r1) or await wait_offer(client, r2)
    assert first
    who = r1 if (await client.get(f"/api/riders/{r1['id']}/offers", headers=auth(r1["token"]))).json()["offers"] else r2
    other = r2 if who is r1 else r1
    second = await wait_offer(client, other, timeout=6)
    assert second and second[0]["order_id"] == o["id"]
    r = await client.post(f"/api/riders/{who['id']}/offers/{first[0]['offer_id']}/accept", headers=auth(who["token"]))
    assert r.status_code == 409 and r.json()["error"]["code"] == "OFFER_EXPIRED"


async def test_rider_offline_after_silence(make_client):
    client = await make_client(rider_offline_seconds=1.0)
    a = await actors(client, riders=1)
    await asyncio.sleep(2.5)
    loc = client.app.state.container.dispatch.loc
    assert await loc.online_count() == 0


async def test_simulated_load_no_double_assignment(client):
    """100 riders (cap 2) vs 300 orders: riders greedily accept everything, in parallel."""
    a = await actors(client, riders=100, restaurants=20, customers=50, capacity=2, spread_km=3.0)
    riders, rests, custs = a["riders"], a["restaurants"], a["customers"]
    sem = asyncio.Semaphore(40)

    async def mk(i):
        async with sem:
            return await to_ready(client, custs[i % len(custs)], rests[i % len(rests)], total=100 + i)

    orders = await asyncio.gather(*(mk(i) for i in range(300)))
    accepted_ok = 0

    loop = asyncio.get_event_loop()
    deadline = loop.time() + 90

    async def rider_loop(rd):
        nonlocal accepted_ok
        while loop.time() < deadline and accepted_ok < 200:
            offers = (await client.get(f"/api/riders/{rd['id']}/offers", headers=auth(rd["token"]))).json()["offers"]
            # Also try to steal: accept the same offer twice in parallel.
            for off in offers:
                url = f"/api/riders/{rd['id']}/offers/{off['offer_id']}/accept"
                rs = await asyncio.gather(client.post(url, headers=auth(rd["token"])), client.post(url, headers=auth(rd["token"])))
                accepted_ok += sum(r.status_code == 200 for r in rs)
            await asyncio.sleep(random.uniform(0.2, 0.5))

    await asyncio.gather(*(rider_loop(r) for r in riders))

    async with client.app.state.container.db.session() as s:
        per_rider = dict((await s.execute(select(Order.rider_id, func.count()).where(Order.rider_id.is_not(None))
                                          .group_by(Order.rider_id))).all())
        assigned = sum(per_rider.values())
        over = [rid for rid, n in per_rider.items() if n > 2]
        loads = {r.id: r.load for r in await s.scalars(select(Rider))}
    assert not over, f"riders over capacity: {over}"
    assert assigned == accepted_ok, "every successful accept maps to exactly one assignment"
    assert all(loads[rid] == n for rid, n in per_rider.items())
    # Safety invariants above are strict; throughput depends on machine speed, so only require most slots filled.
    assert assigned >= 160, f"expected most of the 200 rider slots filled, got {assigned}"
    assert len(orders) == 300


async def test_decline_moves_to_next_rider_immediately(client):
    a = await actors(client, riders=2, spread_km=0.0)
    r1, r2 = a["riders"]
    await client.post(f"/api/riders/{r1['id']}/location", json=CENTER, headers=auth(r1["token"]))
    await client.post(f"/api/riders/{r2['id']}/location", json={"lat": CENTER["lat"] + 0.01, "lng": CENTER["lng"]},
                      headers=auth(r2["token"]))
    o = await to_ready(client, a["customers"][0], a["restaurants"][0])
    first = await wait_offer(client, r1)
    who, other = (r1, r2) if first else (r2, r1)
    first = first or await wait_offer(client, r2)

    url = f"/api/riders/{who['id']}/offers/{first[0]['offer_id']}"
    r = await client.post(url + "/decline", json={"reason": "too far"}, headers=auth(who["token"]))
    assert r.status_code == 200 and r.json()["status"] == "declined"
    assert (await client.post(url + "/decline", headers=auth(who["token"]))).json()["error"]["code"] == "OFFER_DECLINED"
    assert (await client.post(url + "/accept", headers=auth(who["token"]))).status_code == 409

    second = await wait_offer(client, other, timeout=3)  # well under the 30s TTL
    assert second and second[0]["order_id"] == o["id"]
    r = await client.post(f"/api/riders/{other['id']}/offers/{second[0]['offer_id']}/decline", headers=auth(who["token"]))
    assert r.status_code == 403  # can't decline someone else's offer


async def test_safety_net_does_not_duplicate_queued_jobs(make_client):
    client = await make_client(run_workers=False)
    a = await actors(client, riders=0)
    for _ in range(3):
        await to_ready(client, a["customers"][0], a["restaurants"][0])
    d = client.app.state.container.dispatch
    base = await d.queue.depth()
    for _ in range(5):
        assert await d.requeue_stuck() == 0  # all 3 already queued by the READY events
    assert await d.queue.depth() == base == 3


async def test_eta_speed_ignores_waiting(client):
    """A rider who waits, then sets off, must not make the ETA jump up."""
    loc = client.app.state.container.dispatch.loc
    lat, lng, t = CENTER["lat"], CENTER["lng"], 1_000_000.0
    await loc.upsert("r", lat, lng, t)
    for _ in range(12):  # one minute standing still
        t += 5
        pos = await loc.upsert("r", lat, lng, t)
    assert pos.speed_kmh < 2, "stall detection still sees the stop"
    assert pos.travel_speed_kmh == 20.0, "ETA keeps the default speed"
    for _ in range(10):  # then ~30 km/h
        t, lat = t + 5, lat + 30 / 3600 * 5 / 111.2
        pos = await loc.upsert("r", lat, lng, t)
    assert 27 < pos.travel_speed_kmh < 31


async def test_cancel_racing_accept_never_leaks_rider_slot(client):
    a = await actors(client, riders=1, spread_km=0.0)
    r, cust, rest, admin = a["riders"][0], a["customers"][0], a["restaurants"][0], a["admins"][0]
    for _ in range(15):
        o = await to_ready(client, cust, rest)
        offers = await wait_offer(client, r)
        assert offers and offers[0]["order_id"] == o["id"]
        accept, cancel = await asyncio.gather(
            client.post(f"/api/riders/{r['id']}/offers/{offers[0]['offer_id']}/accept", headers=auth(r["token"])),
            client.post(f"/api/orders/{o['id']}/status", json={"status": "CANCELLED"}, headers=auth(admin["token"])))
        assert accept.status_code in (200, 409) and cancel.status_code == 200, (accept.text, cancel.text)
        async with client.app.state.container.db.session() as s:
            assert (await s.get(Order, o["id"])).status == "CANCELLED"
            assert (await s.get(Rider, r["id"])).load == 0
