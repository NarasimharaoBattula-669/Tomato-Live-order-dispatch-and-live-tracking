"""Ports: what the core needs from infrastructure. Adapters in app/adapters implement these.

Swapping Redis GEO for PostGIS, or Redis Streams for SQS/Kafka, means writing a new adapter —
no service code changes.
"""
from dataclasses import dataclass
from typing import AsyncIterator, Protocol


@dataclass(frozen=True)
class RiderPosition:
    rider_id: str
    lat: float
    lng: float
    ts: float
    speed_kmh: float | None = None          # current speed, drops to ~0 when stopped
    travel_speed_kmh: float | None = None   # smoothed speed while moving, used for ETA


class LocationStore(Protocol):
    async def upsert(self, rider_id: str, lat: float, lng: float, ts: float) -> RiderPosition: ...
    async def get(self, rider_id: str) -> RiderPosition | None: ...
    async def nearest(self, lat: float, lng: float, radius_km: float, limit: int) -> list[tuple[str, float]]: ...
    async def evict_stale(self, older_than_ts: float) -> list[str]: ...
    async def is_online(self, rider_id: str, since_ts: float) -> bool: ...
    async def online_count(self) -> int: ...


class EventBus(Protocol):
    """Fan-out pub/sub for realtime consumers (SSE)."""
    async def publish(self, channel: str, message: dict) -> None: ...
    def subscribe(self, channel: str) -> AsyncIterator[dict]: ...


@dataclass(frozen=True)
class QueueMessage:
    id: str
    order_id: str
    attempt: int


class DispatchQueue(Protocol):
    async def enqueue(self, order_id: str, delay_s: float = 0.0, attempt: int = 0, only_if_absent: bool = False) -> bool: ...
    async def consume(self, consumer: str, count: int, block_ms: int) -> list[QueueMessage]: ...
    async def ack(self, msg: QueueMessage) -> None: ...
    async def promote_due(self) -> int: ...
    async def depth(self) -> int: ...


class RateLimiter(Protocol):
    async def hit(self, key: str, limit: int, window_s: int) -> tuple[bool, int]: ...
