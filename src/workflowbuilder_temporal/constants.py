"""Wire constants shared with `@workflowbuilder/temporal`."""

from __future__ import annotations

from typing import Final, Literal

DEFAULT_TASK_QUEUE: Final[str] = "workflow-execution"
RUN_WORKFLOW_NAME: Final[str] = "runWorkflow"
RESOLVE_NODE_UPDATE_NAME: Final[str] = "resolveNode"
PLUGIN_NAME: Final[str] = "workflowbuilder.WorkflowBuilderPlugin"

EXECUTE_NODE_ACTIVITY_NAME: Final[str] = "executeNode"
EMIT_EVENT_ACTIVITY_NAME: Final[str] = "emitEvent"
UPDATE_STATUS_ACTIVITY_NAME: Final[str] = "updateStatus"

RESERVED_ERROR_HANDLE: Final[str] = "errorRoute"
PATCH_RUNNING_STATUS_AT_START: Final[str] = "wb-running-status-at-start"

NODE_ERROR_POLICIES: Final[tuple[str, ...]] = ("fail", "continue", "errorRoute")
NodeErrorPolicy = Literal["fail", "continue", "errorRoute"]

TERMINAL_EXECUTION_STATUSES: Final[tuple[str, ...]] = (
    "completed",
    "incomplete",
    "failed",
    "cancelled",
)
TerminalExecutionStatus = Literal["completed", "incomplete", "failed", "cancelled"]
ExecutionStatus = Literal[
    "pending",
    "running",
    "waiting",
    "cancelling",
    "completed",
    "incomplete",
    "failed",
    "cancelled",
]

TERMINAL_EXECUTION_EVENT_TYPES: Final[tuple[str, ...]] = (
    "execution_completed",
    "execution_incomplete",
    "execution_failed",
    "execution_cancelled",
)
TerminalExecutionEventType = Literal[
    "execution_completed",
    "execution_incomplete",
    "execution_failed",
    "execution_cancelled",
]

ExecutionEventType = Literal[
    "execution_started",
    "node_started",
    "node_waiting",
    "node_completed",
    "node_failed",
    "node_skipped",
    "branch_spawned",
    "branches_joined",
    "execution_completed",
    "execution_incomplete",
    "execution_failed",
    "execution_cancelled",
]

NodeSkipReason = Literal["branch_not_taken", "error_route_not_taken", "upstream_skipped"]

TERMINAL_EVENT_TO_STATUS: Final[dict[str, str]] = {
    "execution_completed": "completed",
    "execution_incomplete": "incomplete",
    "execution_failed": "failed",
    "execution_cancelled": "cancelled",
}

VERDICT_REJECTIONS: Final[tuple[str, ...]] = (
    "verdict_malformed",
    "verdict_for_unknown_node",
    "verdict_already_delivered",
    "node_not_waiting",
)
DELIVERY_REJECTIONS: Final[tuple[str, ...]] = ("run_not_found", "delivery_timeout")
RESOLVE_NODE_REJECTIONS: Final[tuple[str, ...]] = (*VERDICT_REJECTIONS, *DELIVERY_REJECTIONS)

VerdictRejection = Literal[
    "verdict_malformed",
    "verdict_for_unknown_node",
    "verdict_already_delivered",
    "node_not_waiting",
]
ResolveNodeRejection = Literal[
    "verdict_malformed",
    "verdict_for_unknown_node",
    "verdict_already_delivered",
    "node_not_waiting",
    "run_not_found",
    "delivery_timeout",
]


def execution_workflow_id(execution_id: str) -> str:
    """Deterministic Temporal Workflow ID matching `@workflowbuilder/temporal`."""
    return f"execution-{execution_id}"
