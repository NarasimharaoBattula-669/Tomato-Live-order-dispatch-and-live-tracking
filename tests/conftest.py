import json
import os
import time
import uuid

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as aioredis

from app.config import Settings
from app.db.models import Database
from app.main import create_app
from app.services.payments import sign

TEST_DB = os.getenv("TEST_DATABASE_URL", "postgresql+asyncpg://postgres@/tomato_test?host=/tmp")
TEST_REDIS = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15")
SECRET = "whsec_aiopen_r2_test"
CENTER = {"lat": 12.9716, "lng": 77.5946}


def make_settings(**kw) -> Settings:
    base = dict(database_url=TEST_DB, redis_url=TEST_REDIS, enable_eval=True, run_workers=True,
                offer_ttl_seconds=30, dispatch_retry_seconds=0.3, rate_limit_per_minute=100000)
    base.update(kw)
    return Settings(**base)


@pytest_asyncio.fixture
async def make_client():
    clients = []

    async def _make(**kw):
        settings = make_settings(**kw)
        db = Database(settings.database_url)
        await db.drop_all()
        await db.dispose()
        r = aioredis.from_url(settings.redis_url)
        await r.flushdb()
        await r.aclose()
        app = create_app(settings)
        ctx = app.router.lifespan_context(app)
        await ctx.__aenter__()
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test", timeout=30)
        client.app = app
        clients.append((client, ctx))
        return client

    yield _make
    for client, ctx in clients:
        await client.aclose()
        await ctx.__aexit__(None, None, None)


@pytest_asyncio.fixture
async def client(make_client):
    return await make_client()


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def signed(body: dict, t: int | None = None, secret: str = SECRET) -> tuple[bytes, dict]:
    raw = json.dumps(body).encode()
    t = int(time.time()) if t is None else t
    return raw, {"X-Signature": f"t={t},v1={sign(secret, t, raw)}", "Content-Type": "application/json"}


async def actors(client, riders=1, restaurants=1, customers=1, capacity=2, spread_km=1.0, admins=1):
    r = await client.post("/api/eval/actors", json={"riders": riders, "restaurants": restaurants, "customers": customers,
                                                    "admins": admins, "near": CENTER, "rider_capacity": capacity,
                                                    "spread_km": spread_km})
    assert r.status_code == 200, r.text
    return r.json()


async def place(client, customer, restaurant, total=300.0, key=None):
    r = await client.post("/api/orders", json={"restaurant_id": restaurant["id"], "items": [{"name": "x", "qty": 1, "price": total}]},
                          headers={**auth(customer["token"]), "Idempotency-Key": key or uuid.uuid4().hex})
    assert r.status_code == 201, r.text
    return r.json()


async def pay(client, order):
    raw, h = signed({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                     "data": {"order_id": order["id"], "amount": order["total"]}})
    r = await client.post("/api/payments/webhook", content=raw, headers=h)
    assert r.status_code == 200, r.text


async def to_ready(client, customer, restaurant, total=300.0):
    o = await place(client, customer, restaurant, total)
    await pay(client, o)
    for st in ("ACCEPTED", "READY"):
        r = await client.post(f"/api/orders/{o['id']}/status", json={"status": st}, headers=auth(restaurant["token"]))
        assert r.status_code == 200, r.text
    return o


@pytest.fixture
def anyio_backend():
    return "asyncio"
