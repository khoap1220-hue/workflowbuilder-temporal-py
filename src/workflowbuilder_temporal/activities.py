"""Worker-side Temporal activities (`executeNode`, `emitEvent`, `updateStatus`) and store protocol."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Protocol

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .constants import (
    EMIT_EVENT_ACTIVITY_NAME,
    EXECUTE_NODE_ACTIVITY_NAME,
    TERMINAL_EXECUTION_STATUSES,
    UPDATE_STATUS_ACTIVITY_NAME,
)
from .errors import classify_node_error, make_node_error_envelope

NodeExecutorFn = Callable[[dict[str, Any], dict[str, Any]], Awaitable[dict[str, Any]] | dict[str, Any]]


class ExecutionStore(Protocol):
    """
    Persistence port matching `@workflowbuilder/temporal`'s `ExecutionStore`.
    Implementations may provide snake_case (`emit_execution_event` / `update_execution_status`)
    or camelCase (`emitExecutionEvent` / `updateExecutionStatus`) methods.
    """

    async def emit_execution_event(
        self,
        execution_id: str,
        sequence: int,
        event_type: str,
        payload: Any = None,
        node_id: str | None = None,
    ) -> None: ...

    async def update_execution_status(
        self,
        execution_id: str,
        status: str,
        error_message: str | None = None,
        outcome: dict[str, str] | None = None,
    ) -> None: ...


class InMemoryExecutionStore:
    """
    Reference in-memory `ExecutionStore` enforcing `(executionId, sequence)` idempotency
    and terminal-status stickiness (advisory `running`/`waiting` writes never overwrite
    a recorded terminal or `cancelled` status, matching upstream `store.ts`).
    """

    def __init__(self) -> None:
        self.events: dict[str, list[dict[str, Any]]] = {}
        self._seen_sequences: set[tuple[str, int]] = set()
        self.statuses: dict[str, dict[str, Any]] = {}
        self.status_history: dict[str, list[dict[str, Any]]] = {}

    async def emit_execution_event(
        self,
        execution_id: str,
        sequence: int,
        event_type: str,
        payload: Any = None,
        node_id: str | None = None,
    ) -> None:
        dedupe_key = (execution_id, sequence)
        if dedupe_key in self._seen_sequences:
            return
        self._seen_sequences.add(dedupe_key)
        record: dict[str, Any] = {
            "executionId": execution_id,
            "sequence": sequence,
            "type": event_type,
        }
        if payload is not None:
            record["payload"] = payload
        if node_id is not None:
            record["nodeId"] = node_id
        self.events.setdefault(execution_id, []).append(record)

    async def update_execution_status(
        self,
        execution_id: str,
        status: str,
        error_message: str | None = None,
        outcome: dict[str, str] | None = None,
    ) -> None:
        entry: dict[str, Any] = {
            "executionId": execution_id,
            "status": status,
            "errorMessage": error_message,
            "outcome": outcome,
        }
        self.status_history.setdefault(execution_id, []).append(entry)

        existing = self.statuses.get(execution_id)
        if existing is not None and existing["status"] in TERMINAL_EXECUTION_STATUSES:
            # Terminal statuses are sticky: advisory 'running'/'waiting' or late 'cancelled'
            # must never overwrite an already recorded terminal status.
            return
        self.statuses[execution_id] = entry


def resolve_executor(
    executors: Mapping[str, NodeExecutorFn],
    node: Mapping[str, Any],
) -> NodeExecutorFn:
    node_type = str(node.get("type", ""))
    if node_type not in executors:
        raise RuntimeError(f"No executor registered for node type: {node_type}")
    return executors[node_type]


def map_executor_error(error: BaseException, attempt: int) -> BaseException:
    """
    Wrap `PermanentNodeExecutionError` / `TransientNodeExecutionError` into a Temporal
    `ApplicationError` carrying the `wbNodeError: 1` envelope in `details` and setting
    `non_retryable = (classification == "permanent")`. Unclassified exceptions pass through.
    """
    classification = classify_node_error(error)
    if classification is None:
        return error

    code = str(getattr(error, "code", "node_error"))
    envelope = make_node_error_envelope(classification, code, attempt)
    app_err = ApplicationError(
        str(error),
        envelope,
        type=type(error).__name__,
        non_retryable=(classification == "permanent"),
    )
    app_err.__cause__ = error
    return app_err


def _current_activity_attempt() -> int:
    try:
        return activity.info().attempt
    except Exception:
        return 1


async def _call_store_emit(
    store: Any,
    execution_id: str,
    sequence: int,
    event_type: str,
    payload: Any,
    node_id: str | None,
) -> None:
    fn = getattr(store, "emit_execution_event", None) or getattr(store, "emitExecutionEvent", None)
    if fn is None:
        raise TypeError("store must implement emit_execution_event or emitExecutionEvent")
    res = fn(execution_id, sequence, event_type, payload, node_id)
    if inspect.isawaitable(res):
        await res


async def _call_store_status(
    store: Any,
    execution_id: str,
    status: str,
    error_message: str | None,
    outcome: dict[str, str] | None,
) -> None:
    fn = getattr(store, "update_execution_status", None) or getattr(store, "updateExecutionStatus", None)
    if fn is None:
        raise TypeError("store must implement update_execution_status or updateExecutionStatus")
    res = fn(execution_id, status, error_message, outcome)
    if inspect.isawaitable(res):
        await res


def create_activities(
    executors: Mapping[str, NodeExecutorFn],
    store: Any,
) -> list[Callable[..., Awaitable[Any]]]:
    """
    Build the three Temporal activity functions (`executeNode`, `emitEvent`, `updateStatus`)
    ready to pass to `temporalio.worker.Worker(..., activities=create_activities(...))`.
    """

    @activity.defn(name=EXECUTE_NODE_ACTIVITY_NAME)
    async def execute_node(node: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
        executor = resolve_executor(executors, node)
        try:
            maybe_coro = executor(node, context)
            result = await maybe_coro if inspect.isawaitable(maybe_coro) else maybe_coro
            return result
        except BaseException as exc:
            if isinstance(exc, ApplicationError):
                raise
            mapped = map_executor_error(exc, _current_activity_attempt())
            raise mapped from exc

    @activity.defn(name=EMIT_EVENT_ACTIVITY_NAME)
    async def emit_event(
        execution_id: str,
        sequence: int,
        event_type: str,
        payload: Any = None,
        node_id: str | None = None,
    ) -> None:
        await _call_store_emit(store, execution_id, sequence, event_type, payload, node_id)

    @activity.defn(name=UPDATE_STATUS_ACTIVITY_NAME)
    async def update_status(
        execution_id: str,
        status: str,
        error_message: str | None = None,
        outcome: dict[str, str] | None = None,
    ) -> None:
        await _call_store_status(store, execution_id, status, error_message, outcome)

    return [execute_node, emit_event, update_status]
