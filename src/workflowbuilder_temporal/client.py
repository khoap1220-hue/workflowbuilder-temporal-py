"""Client-side `TemporalWorkflowEngine` and worker-side `WorkflowBuilderPlugin`."""

from __future__ import annotations

import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from typing import Any

from temporalio.client import (
    Client,
    RPCError,
    RPCStatusCode,
    WorkflowUpdateFailedError,
    WorkflowUpdateRPCTimeoutOrCancelledError,
)
from temporalio.exceptions import ApplicationError

from .activities import NodeExecutorFn, create_activities
from .constants import (
    DEFAULT_TASK_QUEUE,
    PLUGIN_NAME,
    RESOLVE_NODE_REJECTIONS,
    RESOLVE_NODE_UPDATE_NAME,
    RUN_WORKFLOW_NAME,
    execution_workflow_id,
)
from .profiles import assert_node_activity_profiles, find_profiles_without_executor
from .workflow import create_run_workflow

DEFAULT_RESOLVE_TIMEOUT_MS = 10_000

_logger = logging.getLogger(PLUGIN_NAME)


def map_resolve_node_error(error: BaseException) -> dict[str, Any]:
    """
    Map Temporal Update / RPC exceptions onto `@workflowbuilder/temporal`'s
    structured `ResolveNodeResult` (`{ "error": { "code": ..., "message": ... } }`),
    re-raising unexpected bugs verbatim.
    """
    cause = getattr(error, "cause", None) or getattr(error, "__cause__", None)
    if isinstance(error, WorkflowUpdateFailedError) and isinstance(cause, ApplicationError):
        err_type = cause.type
        if isinstance(err_type, str) and err_type in RESOLVE_NODE_REJECTIONS:
            msg = cause.message or str(cause)
            return {"error": {"code": err_type, "message": msg}}

    if isinstance(error, RPCError) and error.status == RPCStatusCode.NOT_FOUND:
        return {"error": {"code": "run_not_found", "message": error.message}}

    if isinstance(error, WorkflowUpdateRPCTimeoutOrCancelledError):
        return {"error": {"code": "delivery_timeout", "message": str(error)}}

    raise error


class TemporalWorkflowEngine:
    """
    Python counterpart of `@workflowbuilder/temporal/client`'s `TemporalWorkflowEngine`.

    Starts workflows by wire name (`"runWorkflow"`), cancels idempotently, and delivers
    `resolveNode` Workflow Updates with deadline protection and structured rejection mapping.
    """

    def __init__(
        self,
        client: Client | Callable[[], Awaitable[Client] | Client],
        *,
        task_queue: str = DEFAULT_TASK_QUEUE,
        resolve_timeout_ms: int = DEFAULT_RESOLVE_TIMEOUT_MS,
    ) -> None:
        self._client_source = client
        self.task_queue = task_queue
        self.resolve_timeout_ms = resolve_timeout_ms
        self._cached_client: Client | None = None

    async def _get_client(self) -> Client:
        if self._cached_client is not None:
            return self._cached_client
        if callable(self._client_source):
            maybe_coro = self._client_source()
            resolved = await maybe_coro if inspect.isawaitable(maybe_coro) else maybe_coro
        else:
            resolved = self._client_source
        self._cached_client = resolved
        return resolved

    async def submit(self, execution_input: Mapping[str, Any]) -> None:
        client = await self._get_client()
        execution_id = str(execution_input["executionId"])
        await client.start_workflow(
            RUN_WORKFLOW_NAME,
            dict(execution_input),
            id=execution_workflow_id(execution_id),
            task_queue=self.task_queue,
        )

    async def cancel(self, execution_id: str) -> None:
        client = await self._get_client()
        handle = client.get_workflow_handle(execution_workflow_id(execution_id))
        try:
            await handle.cancel()
        except RPCError as exc:
            if exc.status == RPCStatusCode.NOT_FOUND:
                return
            raise

    async def resolve_node(
        self,
        *,
        execution_id: str,
        node_id: str,
        resolution: Mapping[str, Any],
    ) -> dict[str, Any]:
        client = await self._get_client()
        handle = client.get_workflow_handle(execution_workflow_id(execution_id))
        try:
            await handle.execute_update(
                RESOLVE_NODE_UPDATE_NAME,
                {"nodeId": node_id, "resolution": dict(resolution)},
                rpc_timeout=timedelta(milliseconds=self.resolve_timeout_ms),
            )
            return {}
        except BaseException as exc:
            return map_resolve_node_error(exc)


class WorkflowBuilderPlugin:
    """
    Worker configuration helper matching `@workflowbuilder/temporal`'s `WorkflowBuilderPlugin`.

    Validates `node_activity_profiles` at worker startup, warns when a profile names a node
    type missing from `executors`, and exposes `workflows`, `activities`, and `task_queue`
    for `temporalio.worker.Worker`.
    """

    name: str = PLUGIN_NAME

    def __init__(
        self,
        *,
        executors: Mapping[str, NodeExecutorFn],
        store: Any,
        task_queue: str = DEFAULT_TASK_QUEUE,
        node_activity_profiles: Mapping[str, Any] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.task_queue = task_queue
        if node_activity_profiles is not None:
            assert_node_activity_profiles(node_activity_profiles)
            unmatched = find_profiles_without_executor(node_activity_profiles, executors)
            if unmatched:
                active_logger = logger or _logger
                rendered = ", ".join(repr(t) for t in unmatched)
                active_logger.warning(
                    "nodeActivityProfiles has no matching executor for %s. "
                    "Check the spelling against the executors registered on this worker.",
                    rendered,
                )

        self.activities = create_activities(executors=executors, store=store)
        self.workflow_cls = create_run_workflow(node_activity_profiles=node_activity_profiles)
        self.workflows = [self.workflow_cls]
