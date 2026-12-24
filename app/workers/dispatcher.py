"""Background loops. Run in-process (RUN_WORKERS=true) or standalone: `python -m app.workers.dispatcher`.

Never runs inside an HTTP request: the API only enqueues.
"""
import asyncio
import logging
import os
import socket
import time

from app.config import Settings
from app.ports.interfaces import DispatchQueue, LocationStore
from app.services.dispatch import DispatchService

log = logging.getLogger("tomato.worker")


class DispatchWorker:
    def __init__(self, dispatch: DispatchService, queue: DispatchQueue, loc: LocationStore, settings: Settings):
        self.dispatch, self.queue, self.loc, self.cfg = dispatch, queue, loc, settings
        self.name = f"{socket.gethostname()}-{os.getpid()}"
        self._tasks: list[asyncio.Task] = []
        self._stop = asyncio.Event()
        self.stats = {"processed": 0, "offered": 0, "no_rider": 0, "expired": 0, "evicted": 0}

    def start(self) -> None:
        loops = [self._consume_loop(i) for i in range(self.cfg.dispatch_concurrency)]
        loops += [self._every(0.25, self.queue.promote_due), self._every(1.0, self._sweep),
                  self._every(10.0, self.dispatch.requeue_stuck)]
        self._tasks = [asyncio.create_task(c) for c in loops]

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _consume_loop(self, i: int) -> None:
        consumer = f"{self.name}-{i}"
        while not self._stop.is_set():
            try:
                for msg in await self.queue.consume(consumer, count=10, block_ms=1000):
                    await self._handle(msg)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("consume loop error")
                await asyncio.sleep(0.5)

    async def _handle(self, msg) -> None:
        try:
            res = await self.dispatch.dispatch(msg.order_id)
            self.stats["processed"] += 1
            await self.queue.ack(msg)  # clears the dedupe marker before any retry is scheduled
            if res.outcome == "offered":
                self.stats["offered"] += 1
            elif res.outcome == "no_rider":
                self.stats["no_rider"] += 1
                backoff = min(self.cfg.dispatch_retry_seconds * (1 + msg.attempt * 0.5), 10.0)
                await self.queue.enqueue(msg.order_id, delay_s=backoff, attempt=msg.attempt + 1)
        except Exception:
            log.exception("dispatch failed for %s (will be redelivered)", msg.order_id)

    async def _sweep(self) -> None:
        self.stats["expired"] += len(await self.dispatch.expire_offers())
        self.stats["evicted"] += len(await self.loc.evict_stale(time.time() - self.cfg.rider_offline_seconds))

    async def _every(self, seconds: float, fn) -> None:
        while not self._stop.is_set():
            try:
                await fn()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("periodic task %s failed", getattr(fn, "__name__", fn))
            await asyncio.sleep(seconds)


async def _main() -> None:
    from app.container import build_container
    logging.basicConfig(level=logging.INFO)
    c = await build_container()
    c.worker.start()
    try:
        await asyncio.Event().wait()
    finally:
        await c.worker.stop()
        await c.close()


if __name__ == "__main__":
    asyncio.run(_main())
