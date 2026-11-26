"""Temporal `runWorkflow` interpreter and `resolveNode` Workflow Update handler."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, ClassVar

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError, CancelledError as TemporalCancelledError

from .constants import (
    EMIT_EVENT_ACTIVITY_NAME,
    EXECUTE_NODE_ACTIVITY_NAME,
    RESOLVE_NODE_UPDATE_NAME,
    RUN_WORKFLOW_NAME,
    UPDATE_STATUS_ACTIVITY_NAME,
)
from .graph_runner import run_graph
from .profiles import (
    DEFAULT_DATABASE_ACTIVITY_PROFILE,
    freeze_node_activity_profiles,
    parse_duration_timedelta,
    resolve_from_validated_profiles,
)
from .sequenced_emitter import SequencedEventEmitter
from .verdict import validate_verdict


class _TemporalActivityRunner:
    def __init__(
        self,
        profiles: Mapping[str, Any],
        waits: dict[str, dict[str, Any]],
    ) -> None:
        self._profiles = profiles
        self._waits = waits

    async def execute_node(self, node: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
        opts = resolve_from_validated_profiles(node, self._profiles)
        timeout = parse_duration_timedelta(opts["startToCloseTimeout"])
        retry_policy = RetryPolicy(maximum_attempts=opts["retry"]["maximumAttempts"])
        summary = opts.get("summary")
        result = await workflow.execute_activity(
            EXECUTE_NODE_ACTIVITY_NAME,
            args=[node, context],
            start_to_close_timeout=timeout,
            retry_policy=retry_policy,
            summary=summary,
        )
        return result  # type: ignore[no-any-return]

    async def await_resolution(self, node_id: str) -> dict[str, Any]:
        self._waits[node_id] = {"status": "waiting"}
        try:
            await workflow.wait_condition(
                lambda: self._waits.get(node_id, {}).get("status") == "resolved"
            )
            return dict(self._waits[node_id]["resolution"])
        finally:
            if self._waits.get(node_id, {}).get("status") == "waiting":
                self._waits.pop(node_id, None)


def _make_database_persistence() -> tuple[Any, Any]:
    db_timeout = parse_duration_timedelta(DEFAULT_DATABASE_ACTIVITY_PROFILE["startToCloseTimeout"])
    db_retry = RetryPolicy(maximum_attempts=DEFAULT_DATABASE_ACTIVITY_PROFILE["retry"]["maximumAttempts"])

    async def _emit(
        execution_id: str,
        sequence: int,
        event_type: str,
        payload: Any = None,
        node_id: str | None = None,
    ) -> None:
        await workflow.execute_activity(
            EMIT_EVENT_ACTIVITY_NAME,
            args=[execution_id, sequence, event_type, payload, node_id],
            start_to_close_timeout=db_timeout,
            retry_policy=db_retry,
        )

    async def _update_status(
        execution_id: str,
        status: str,
        error_message: str | None = None,
        outcome: dict[str, str] | None = None,
    ) -> None:
        await workflow.execute_activity(
            UPDATE_STATUS_ACTIVITY_NAME,
            args=[execution_id, status, error_message, outcome],
            start_to_close_timeout=db_timeout,
            retry_policy=db_retry,
        )

    return _emit, _update_status


class _BaseRunWorkflow:
    """Shared workflow state & execution logic; Temporal entrypoints live directly on subclasses."""

    _node_activity_profiles: ClassVar[Mapping[str, Any]] = MappingProxyType({})

    def __init__(self) -> None:
        self._waits: dict[str, dict[str, Any]] = {}
        self._known_nodes: set[str] = set()

    async def _execute_run(self, execution_input: dict[str, Any]) -> None:
        definition = execution_input.get("definition") or {}
        self._known_nodes = {str(n["id"]) for n in definition.get("nodes", [])}

        emit_fn, status_fn = _make_database_persistence()
        events = SequencedEventEmitter(emit_fn=emit_fn, update_status_fn=status_fn)
        runner = _TemporalActivityRunner(profiles=self._node_activity_profiles, waits=self._waits)
        execution_id = str(execution_input["executionId"])

        try:
            outcome = await run_graph(
                execution_input=execution_input,
                runner=runner,
                raw_events=events,
                is_patched=workflow.patched,
            )
        except (asyncio.CancelledError, TemporalCancelledError):
            await asyncio.shield(
                events.emit_event(execution_id, "execution_cancelled", {"reason": "user_request"})
            )
            await asyncio.shield(events.update_status(execution_id, "cancelled"))
            raise

        if outcome.get("status") == "failed":
            err = outcome.get("error") or {}
            raise ApplicationError(
                str(err.get("message", "Workflow execution failed")),
                type=str(err.get("code") or "WorkflowExecutionFailed"),
                non_retryable=True,
            )

    def _apply_verdict(self, verdict: Any) -> None:
        node_id = str(verdict["nodeId"])
        resolution = dict(verdict["resolution"])
        self._waits[node_id] = {"status": "resolved", "resolution": resolution}

    def _check_verdict(self, verdict: Any) -> None:
        validate_verdict(verdict, self._known_nodes, self._waits)


def _build_workflow_class(
    cls_name: str,
    frozen_profiles: Mapping[str, Any],
) -> type[_BaseRunWorkflow]:
    async def run(self: _BaseRunWorkflow, execution_input: dict[str, Any]) -> None:
        await self._execute_run(execution_input)

    def resolve_node(self: _BaseRunWorkflow, verdict: Any) -> None:
        self._apply_verdict(verdict)

    def validate_resolve_node(self: _BaseRunWorkflow, verdict: Any) -> None:
        self._check_verdict(verdict)

    run.__qualname__ = f"{cls_name}.run"
    resolve_node.__qualname__ = f"{cls_name}.resolve_node"
    validate_resolve_node.__qualname__ = f"{cls_name}.validate_resolve_node"

    decorated_run = workflow.run(run)
    decorated_update = workflow.update(name=RESOLVE_NODE_UPDATE_NAME)(resolve_node)
    decorated_update.validator(validate_resolve_node)

    configured_cls = type(
        cls_name,
        (_BaseRunWorkflow,),
        {
            "__module__": __name__,
            "__qualname__": cls_name,
            "_node_activity_profiles": frozen_profiles,
            "run": decorated_run,
            "resolve_node": decorated_update,
            "validate_resolve_node": validate_resolve_node,
        },
    )
    return workflow.defn(name=RUN_WORKFLOW_NAME, sandboxed=False)(configured_cls)


RunWorkflow = _build_workflow_class("RunWorkflow", MappingProxyType({}))


def create_run_workflow(
    node_activity_profiles: Mapping[str, Any] | None = None,
) -> type[_BaseRunWorkflow]:
    """
    Factory mirroring `@workflowbuilder/temporal`'s `createRunWorkflow({ nodeActivityProfiles })`.

    Validates and freezes `node_activity_profiles` at registration time and returns a
    `@workflow.defn(name="runWorkflow", sandboxed=False)` workflow class.
    """
    frozen_profiles = freeze_node_activity_profiles(node_activity_profiles or {})
    if not frozen_profiles:
        return RunWorkflow
    return _build_workflow_class("ConfiguredRunWorkflow", frozen_profiles)
