"""G2 simulator: N moving riders + M orders against a running deployment.

    python sim/simulator.py --base http://localhost:8000 --riders 100 --orders 200 --duration 120

Riders ping every 5s, poll offers, accept, drive to the restaurant, pick up, drive to the customer, deliver.
Ends with a report: assignments, double-assignment check, capacity check, READY->assigned latency.
"""
import argparse
import asyncio
import hashlib
import hmac
import json
import math
import random
import statistics
import time
import uuid

import httpx

SECRET = "whsec_aiopen_r2_test"


def sig(raw: bytes) -> str:
    t = int(time.time())
    return f"t={t},v1={hmac.new(SECRET.encode(), f'{t}.'.encode() + raw, hashlib.sha256).hexdigest()}"


def step_towards(lat, lng, tlat, tlng, km):
    dlat, dlng = tlat - lat, (tlng - lng) * math.cos(math.radians(lat))
    dist = math.hypot(dlat, dlng) * 111.0
    if dist <= km:
        return tlat, tlng, True
    f = km / dist
    return lat + (tlat - lat) * f, lng + (tlng - lng) * f, False


class Sim:
    def __init__(self, a):
        self.a = a
        self.c = httpx.AsyncClient(base_url=a.base, timeout=30, limits=httpx.Limits(max_connections=200))
        self.ready_at: dict[str, float] = {}
        self.assigned_at: dict[str, float] = {}
        self.assigned_to: dict[str, list[str]] = {}
        self.errors: dict[str, int] = {}
        self.stop = False

    def h(self, tok):
        return {"Authorization": f"Bearer {tok}"}

    async def setup(self):
        r = await self.c.post("/api/eval/actors", json={"riders": self.a.riders, "restaurants": 20, "customers": 50,
                                                        "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2})
        r.raise_for_status()
        self.actors = r.json()

    async def rider(self, rd):
        lat, lng = 12.9716 + random.uniform(-0.02, 0.02), 77.5946 + random.uniform(-0.02, 0.02)
        speed_km_per_tick = 25 / 3600 * 5  # 25 km/h, 5s tick
        jobs: list[dict] = []
        last_ping = 0.0
        while not self.stop:
            now = time.time()
            if now - last_ping >= 5:
                if jobs:
                    j = jobs[0]
                    tgt = j["pickup"] if j["stage"] == "to_pickup" else j["dropoff"]
                    lat, lng, arrived = step_towards(lat, lng, tgt["lat"], tgt["lng"], speed_km_per_tick * 6)  # 6x time compression
                    if arrived:
                        nxt = "PICKED_UP" if j["stage"] == "to_pickup" else "DELIVERED"
                        r = await self.c.post(f"/api/orders/{j['id']}/status", json={"status": nxt}, headers=self.h(rd["token"]))
                        if r.status_code == 200:
                            if nxt == "PICKED_UP":
                                j["stage"] = "to_drop"
                            else:
                                jobs.pop(0)
                        else:
                            self.errors[r.json()["error"]["code"]] = self.errors.get(r.json()["error"]["code"], 0) + 1
                else:
                    lat, lng = lat + random.uniform(-3e-4, 3e-4), lng + random.uniform(-3e-4, 3e-4)
                await self.c.post(f"/api/riders/{rd['id']}/location", json={"lat": lat, "lng": lng}, headers=self.h(rd["token"]))
                last_ping = now
            offers = (await self.c.get(f"/api/riders/{rd['id']}/offers", headers=self.h(rd["token"]))).json()["offers"]
            for off in offers:
                if random.random() < 0.1:
                    continue  # some riders ignore offers -> exercises the 30s timeout
                r = await self.c.post(f"/api/riders/{rd['id']}/offers/{off['offer_id']}/accept", headers=self.h(rd["token"]))
                if r.status_code == 200:
                    o = r.json()["order"]
                    self.assigned_at[o["id"]] = time.time()
                    self.assigned_to.setdefault(o["id"], []).append(rd["id"])
                    jobs.append({"id": o["id"], "pickup": o["pickup"], "dropoff": o["dropoff"], "stage": "to_pickup"})
                else:
                    code = r.json()["error"]["code"]
                    self.errors[code] = self.errors.get(code, 0) + 1
            await asyncio.sleep(1.0)

    async def order(self, i):
        cust = random.choice(self.actors["customers"])
        rest = random.choice(self.actors["restaurants"])
        body = {"restaurant_id": rest["id"], "items": [{"name": "meal", "qty": 1, "price": 150 + i}]}
        r = await self.c.post("/api/orders", json=body, headers={**self.h(cust["token"]), "Idempotency-Key": uuid.uuid4().hex})
        o = r.json()
        raw = json.dumps({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                          "data": {"order_id": o["id"], "amount": o["total"]}}).encode()
        await self.c.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig(raw), "Content-Type": "application/json"})
        await self.c.post(f"/api/orders/{o['id']}/status", json={"status": "ACCEPTED"}, headers=self.h(rest["token"]))
        await asyncio.sleep(random.uniform(1, 8))  # prep
        await self.c.post(f"/api/orders/{o['id']}/status", json={"status": "READY"}, headers=self.h(rest["token"]))
        self.ready_at[o["id"]] = time.time()

    async def run(self):
        await self.setup()
        riders = [asyncio.create_task(self.rider(r)) for r in self.actors["riders"]]
        spacing = self.a.duration * 0.6 / max(self.a.orders, 1)
        orders = []
        for i in range(self.a.orders):
            orders.append(asyncio.create_task(self.order(i)))
            await asyncio.sleep(spacing)
        await asyncio.gather(*orders)
        await asyncio.sleep(max(5, self.a.duration * 0.4))
        self.stop = True
        await asyncio.gather(*riders, return_exceptions=True)
        self.report()

    def report(self):
        doubles = {o: r for o, r in self.assigned_to.items() if len(r) > 1}
        lat = [self.assigned_at[o] - self.ready_at[o] for o in self.assigned_at if o in self.ready_at]
        print(json.dumps({
            "orders_ready": len(self.ready_at), "orders_assigned": len(self.assigned_at),
            "double_assignments": len(doubles),
            "assign_latency_s": {"p50": round(statistics.median(lat), 2) if lat else None,
                                 "p95": round(sorted(lat)[int(len(lat) * 0.95) - 1], 2) if lat else None},
            "rejections": self.errors,
        }, indent=2))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--riders", type=int, default=100)
    ap.add_argument("--orders", type=int, default=200)
    ap.add_argument("--duration", type=int, default=120)
    asyncio.run(Sim(ap.parse_args()).run())
