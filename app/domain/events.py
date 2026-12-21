"""In-process domain event dispatcher.

Services publish facts ("order.status_changed"); other modules subscribe.
This keeps orders unaware of dispatch, tracking, etc. — handlers are wired in app/container.py.
"""
import asyncio
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

log = logging.getLogger("tomato.events")

Handler = Callable[["DomainEvent"], Awaitable[None]]


@dataclass(frozen=True)
class DomainEvent:
    name: str
    order_id: str | None = None
    data: dict[str, Any] = field(default_factory=dict)


class EventDispatcher:
    def __init__(self) -> None:
        self._handlers: dict[str, list[Handler]] = defaultdict(list)

    def on(self, name: str, handler: Handler) -> None:
        self._handlers[name].append(handler)

    async def emit(self, event: DomainEvent) -> None:
        handlers = self._handlers.get(event.name, []) + self._handlers.get("*", [])
        results = await asyncio.gather(*(h(event) for h in handlers), return_exceptions=True)
        for r in results:
            if isinstance(r, Exception):
                log.error("handler failed for %s: %r", event.name, r)
