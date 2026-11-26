"""Monotonically sequenced event emitter serializing persistence in call order."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any


class SequencedEventEmitter:
    """
    Assigns dense ascending `sequence` numbers synchronously in call order and
    serializes persistence calls one at a time via an `asyncio.Lock` (FIFO in CPython),
    preventing out-of-order commits on SSE cursor drains while ensuring a single
    failed write never poisons subsequent emissions.
    """

    def __init__(
        self,
        emit_fn: Callable[[str, int, str, Any, str | None], Awaitable[None]],
        update_status_fn: Callable[[str, str, str | None, dict[str, str] | None], Awaitable[None]],
    ) -> None:
        self._emit_fn = emit_fn
        self._update_status_fn = update_status_fn
        self._sequence = 0
        self._lock = asyncio.Lock()

    @property
    def current_sequence(self) -> int:
        return self._sequence

    async def emit_event(
        self,
        execution_id: str,
        event_type: str,
        payload: Any = None,
        node_id: str | None = None,
    ) -> None:
        self._sequence += 1
        assigned = self._sequence
        async with self._lock:
            await self._emit_fn(execution_id, assigned, event_type, payload, node_id)

    async def update_status(
        self,
        execution_id: str,
        status: str,
        error_message: str | None = None,
        outcome: dict[str, str] | None = None,
    ) -> None:
        async with self._lock:
            await self._update_status_fn(execution_id, status, error_message, outcome)
