"""Deterministic copy-on-write secret redaction for execution event payloads."""

from __future__ import annotations

import re
from typing import Any, Final, Protocol

REDACTED: Final[str] = "[REDACTED]"
TRUNCATED: Final[str] = "[TRUNCATED]"
MAX_DEPTH: Final[int] = 64

SENSITIVE_KEY_RULES: Final[dict[str, tuple[str, ...]]] = {
    "contains": (
        "apikey",
        "secret",
        "password",
        "passwd",
        "credential",
        "authorization",
        "accesskey",
        "privatekey",
        "connectionstring",
    ),
    "endsWith": ("token",),
    "equals": ("auth", "bearer", "cookie", "setcookie", "pwd"),
}

_NORMALIZE_RE = re.compile(r"[-_]")


def is_sensitive_key(key: str) -> bool:
    """Match sensitive keys without false-positiving on `maxTokens`, `tokenizer`, or `author`."""
    normalized = _NORMALIZE_RE.sub("", key.lower())
    if any(rule in normalized for rule in SENSITIVE_KEY_RULES["contains"]):
        return True
    if any(normalized.endswith(rule) for rule in SENSITIVE_KEY_RULES["endsWith"]):
        return True
    return normalized in SENSITIVE_KEY_RULES["equals"]


def _redact_value(value: Any, depth: int) -> Any:
    if depth > MAX_DEPTH:
        return TRUNCATED
    if isinstance(value, list):
        return [_redact_value(item, depth + 1) for item in value]
    if isinstance(value, tuple):
        return [_redact_value(item, depth + 1) for item in value]
    if isinstance(value, dict):
        return {
            str(k): REDACTED if is_sensitive_key(str(k)) else _redact_value(v, depth + 1)
            for k, v in value.items()
        }
    return value


def redact_sensitive(value: Any) -> Any:
    """Return a redacted copy of `value` without mutating caller inputs."""
    return _redact_value(value, 0)


class EventEmitterLike(Protocol):
    async def emit_event(
        self,
        execution_id: str,
        event_type: str,
        payload: Any = None,
        node_id: str | None = None,
    ) -> None: ...

    async def update_status(
        self,
        execution_id: str,
        status: str,
        error_message: str | None = None,
        outcome: dict[str, str] | None = None,
    ) -> None: ...


class _RedactingEventEmitter:
    def __init__(self, inner: EventEmitterLike) -> None:
        self._inner = inner

    async def emit_event(
        self,
        execution_id: str,
        event_type: str,
        payload: Any = None,
        node_id: str | None = None,
    ) -> None:
        redacted = redact_sensitive(payload) if payload is not None else None
        await self._inner.emit_event(execution_id, event_type, redacted, node_id)

    async def update_status(
        self,
        execution_id: str,
        status: str,
        error_message: str | None = None,
        outcome: dict[str, str] | None = None,
    ) -> None:
        await self._inner.update_status(execution_id, status, error_message, outcome)


def with_redacted_payloads(events: EventEmitterLike) -> EventEmitterLike:
    """Wrap an `EventEmitterPort` so every emitted payload is copy-on-write redacted."""
    return _RedactingEventEmitter(events)
