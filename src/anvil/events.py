"""Structured, in-process events for the orchestrator and future UI clients."""

import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from pydantic import BaseModel

logger = logging.getLogger(__name__)


class AnvilEvent(BaseModel):
    timestamp: str
    task_id: str
    event_type: str
    payload: dict[str, Any]


EventSubscriber = Callable[[AnvilEvent], Awaitable[None] | None]


class EventBus:
    """Dispatch in subscription order; await emit() to finish delivery.

    Subscribers may change subscriptions during delivery. Those changes apply
    to the next event, and an ordinary subscriber error only gets logged.
    """

    def __init__(self) -> None:
        self._subscribers: list[EventSubscriber] = []

    def subscribe(self, callback: EventSubscriber) -> None:
        if callback not in self._subscribers:
            self._subscribers.append(callback)

    def unsubscribe(self, callback: EventSubscriber) -> None:
        if callback in self._subscribers:
            self._subscribers.remove(callback)

    async def emit(self, event: AnvilEvent) -> None:
        for callback in tuple(self._subscribers):
            try:
                result = callback(event)
                if inspect.isawaitable(result):
                    await result
            except Exception:
                logger.exception("Event subscriber failed for %s", event.event_type)
