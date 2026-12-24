"""Redis implementations of the ports."""
import json
import time
from typing import AsyncIterator

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from app.domain.geo import ewma, haversine_km
from app.ports.interfaces import QueueMessage, RiderPosition

GEO_KEY = "riders:geo"        # GEO set of ONLINE riders
SEEN_KEY = "riders:seen"      # ZSET rider_id -> last ping ts
POS_KEY = "rider:{}:pos"      # HASH lat,lng,ts,speed

# Atomically remove riders whose last ping is older than ARGV[1].
_EVICT_LUA = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('ZREM', KEYS[2], id)
end
return ids
"""


class RedisLocationStore:
    def __init__(self, r: aioredis.Redis, max_speed_kmh: float = 80.0, default_speed_kmh: float = 20.0,
                 moving_kmh: float = 5.0):
        self.r = r
        self.max_speed = max_speed_kmh
        self.default_speed = default_speed_kmh
        self.moving = moving_kmh
        self._evict = r.register_script(_EVICT_LUA)

    async def upsert(self, rider_id: str, lat: float, lng: float, ts: float) -> RiderPosition:
        key = POS_KEY.format(rider_id)
        prev = await self.r.hgetall(key)
        speed = float(prev["speed"]) if prev.get("speed") else None
        travel = float(prev.get("travel") or self.default_speed)
        if prev.get("ts"):
            dt = ts - float(prev["ts"])
            if 0.5 < dt < 120:
                sample = haversine_km(float(prev["lat"]), float(prev["lng"]), lat, lng) / dt * 3600
                sample = min(sample, self.max_speed)
                speed = ewma(speed, sample)
                if sample >= self.moving:  # waiting at a restaurant or light must not inflate the ETA
                    travel = ewma(travel, sample)
        mapping = {"lat": lat, "lng": lng, "ts": ts, "travel": round(travel, 3)}
        if speed is not None:
            mapping["speed"] = round(speed, 3)
        async with self.r.pipeline(transaction=True) as p:
            p.geoadd(GEO_KEY, (lng, lat, rider_id))
            p.zadd(SEEN_KEY, {rider_id: ts})
            p.hset(key, mapping=mapping)
            p.expire(key, 3600)
            await p.execute()
        return RiderPosition(rider_id, lat, lng, ts, speed, travel)

    async def get(self, rider_id: str) -> RiderPosition | None:
        h = await self.r.hgetall(POS_KEY.format(rider_id))
        if not h:
            return None
        return RiderPosition(rider_id, float(h["lat"]), float(h["lng"]), float(h["ts"]),
                             float(h["speed"]) if h.get("speed") else None,
                             float(h["travel"]) if h.get("travel") else None)

    async def nearest(self, lat: float, lng: float, radius_km: float, limit: int) -> list[tuple[str, float]]:
        res = await self.r.geosearch(GEO_KEY, longitude=lng, latitude=lat, radius=radius_km, unit="km",
                                     sort="ASC", count=limit, withdist=True)
        return [(rid, float(d)) for rid, d in res]

    async def evict_stale(self, older_than_ts: float) -> list[str]:
        return list(await self._evict(keys=[SEEN_KEY, GEO_KEY], args=[older_than_ts]))

    async def is_online(self, rider_id: str, since_ts: float) -> bool:
        s = await self.r.zscore(SEEN_KEY, rider_id)
        return s is not None and s >= since_ts

    async def online_count(self) -> int:
        return await self.r.zcard(SEEN_KEY)


class RedisEventBus:
    def __init__(self, r: aioredis.Redis):
        self.r = r

    async def publish(self, channel: str, message: dict) -> None:
        await self.r.publish(channel, json.dumps(message, default=str))

    async def subscribe(self, channel: str) -> AsyncIterator[dict]:
        ps = self.r.pubsub()
        await ps.subscribe(channel)
        try:
            while True:
                msg = await ps.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is None:
                    yield {"type": "_tick"}
                    continue
                yield json.loads(msg["data"])
        finally:
            await ps.unsubscribe(channel)
            await ps.aclose()


STREAM = "dispatch:stream"
GROUP = "dispatchers"
DELAYED = "dispatch:delayed"
INQ = "dispatch:inq:{}"   # marker: order already has a queued job (dedupe for the safety-net sweep)
INQ_TTL = 60

# Move due delayed jobs into the stream atomically.
_PROMOTE_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 200)
for _, m in ipairs(due) do
  redis.call('ZREM', KEYS[1], m)
  local sep = string.find(m, '|')
  redis.call('XADD', KEYS[2], 'MAXLEN', '~', 100000, '*', 'order_id', string.sub(m, 1, sep-1), 'attempt', string.sub(m, sep+1))
end
return #due
"""


class RedisStreamQueue:
    """Redis Streams + consumer group = at-least-once delivery; a ZSET holds delayed retries."""

    def __init__(self, r: aioredis.Redis, reclaim_idle_ms: int = 15000):
        self.r = r
        self.reclaim_idle_ms = reclaim_idle_ms
        self._promote = r.register_script(_PROMOTE_LUA)
        self._ready = False

    async def _ensure_group(self) -> None:
        if self._ready:
            return
        try:
            await self.r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise
        self._ready = True

    async def enqueue(self, order_id: str, delay_s: float = 0.0, attempt: int = 0, only_if_absent: bool = False) -> bool:
        marker = INQ.format(order_id)
        if only_if_absent:
            if not await self.r.set(marker, 1, nx=True, ex=INQ_TTL):
                return False  # already queued or waiting for a retry
        else:
            await self.r.set(marker, 1, ex=INQ_TTL)
        if delay_s > 0:
            await self.r.zadd(DELAYED, {f"{order_id}|{attempt}": time.time() + delay_s})
        else:
            await self.r.xadd(STREAM, {"order_id": order_id, "attempt": attempt}, maxlen=100000, approximate=True)
        return True

    async def consume(self, consumer: str, count: int, block_ms: int) -> list[QueueMessage]:
        await self._ensure_group()
        out: list[QueueMessage] = []
        # Reclaim messages from crashed consumers first.
        _, claimed, *_ = await self.r.xautoclaim(STREAM, GROUP, consumer, self.reclaim_idle_ms, "0-0", count=count)
        entries = list(claimed or [])
        if len(entries) < count:
            res = await self.r.xreadgroup(GROUP, consumer, {STREAM: ">"}, count=count - len(entries), block=block_ms)
            for _, msgs in res or []:
                entries.extend(msgs)
        for mid, fields in entries:
            if fields:
                out.append(QueueMessage(mid, fields["order_id"], int(fields.get("attempt", 0))))
            else:
                await self.r.xack(STREAM, GROUP, mid)
        return out

    async def ack(self, msg: QueueMessage) -> None:
        async with self.r.pipeline(transaction=False) as p:
            p.xack(STREAM, GROUP, msg.id)
            p.xdel(STREAM, msg.id)
            p.delete(INQ.format(msg.order_id))
            await p.execute()

    async def promote_due(self) -> int:
        return int(await self._promote(keys=[DELAYED, STREAM], args=[time.time()]))

    async def depth(self) -> int:
        await self._ensure_group()
        info = await self.r.xinfo_groups(STREAM)
        lag = sum(int(g.get("lag") or 0) + int(g.get("pending") or 0) for g in info)
        return lag + await self.r.zcard(DELAYED)


class RedisRateLimiter:
    """Fixed-window counter per key."""

    def __init__(self, r: aioredis.Redis):
        self.r = r

    async def hit(self, key: str, limit: int, window_s: int) -> tuple[bool, int]:
        bucket = f"rl:{key}:{int(time.time() // window_s)}"
        async with self.r.pipeline(transaction=True) as p:
            p.incr(bucket)
            p.expire(bucket, window_s + 1)
            n, _ = await p.execute()
        return n <= limit, max(0, limit - n)

