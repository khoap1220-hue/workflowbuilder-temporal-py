"""`resolveNode` Workflow Update validator matching `@workflowbuilder/temporal`."""

from __future__ import annotations

from collections.abc import Mapping, Set as AbstractSet
from typing import Any, Final

from temporalio.exceptions import ApplicationError

from .constants import RESERVED_ERROR_HANDLE

VERDICT_REJECTION_MESSAGES: Final[dict[str, dict[str, str]]] = {
    "not_an_object": {
        "code": "verdict_malformed",
        "message": "update input must be a { nodeId, resolution } object",
    },
    "node_id_blank": {
        "code": "verdict_malformed",
        "message": "nodeId must be a non-empty string",
    },
    "resolution_not_an_object": {
        "code": "verdict_malformed",
        "message": "resolution must be an object",
    },
    "unknown_resolution_key": {
        "code": "verdict_malformed",
        "message": "unknown resolution key '{value}'",
    },
    "next_port_invalid": {
        "code": "verdict_malformed",
        "message": "nextPort must be a non-empty string other than the reserved 'errorRoute'",
    },
    "outcome_invalid": {
        "code": "verdict_malformed",
        "message": "outcome must be an object carrying exactly value and resolvedBy, both non-empty strings",
    },
    "unknown_node": {
        "code": "verdict_for_unknown_node",
        "message": "no node '{value}' in this run",
    },
    "already_delivered": {
        "code": "verdict_already_delivered",
        "message": "node '{value}' already has a verdict",
    },
    "not_waiting": {
        "code": "node_not_waiting",
        "message": "node '{value}' is not waiting for a verdict",
    },
}

_ALLOWED_RESOLUTION_KEYS: Final[frozenset[str]] = frozenset({"output", "nextPort", "outcome"})


def _reject(key: str, value: str = "") -> ApplicationError:
    entry = VERDICT_REJECTION_MESSAGES[key]
    msg = entry["message"].replace("{value}", value)
    return ApplicationError(msg, type=entry["code"], non_retryable=True)


def _is_filled_str(candidate: Any) -> bool:
    return isinstance(candidate, str) and candidate.strip() != ""


def _is_valid_outcome(candidate: Any) -> bool:
    if not isinstance(candidate, dict):
        return False
    if set(candidate.keys()) != {"value", "resolvedBy"}:
        return False
    return _is_filled_str(candidate.get("value")) and _is_filled_str(candidate.get("resolvedBy"))


def validate_verdict(
    verdict: Any,
    known_nodes: AbstractSet[str],
    waits: Mapping[str, Mapping[str, Any]],
) -> None:
    """
    Validate a `resolveNode` Workflow Update payload before acceptance.

    Raises non-retryable `temporalio.exceptions.ApplicationError` with exact
    `VerdictRejection` codes (`verdict_malformed`, `verdict_for_unknown_node`,
    `verdict_already_delivered`, `node_not_waiting`) so Temporal rejects invalid
    updates cleanly without writing to Event History or failing the workflow task.
    """
    if not isinstance(verdict, dict):
        raise _reject("not_an_object")

    node_id = verdict.get("nodeId")
    resolution = verdict.get("resolution")

    if not isinstance(node_id, str) or len(node_id) == 0:
        raise _reject("node_id_blank")

    if not isinstance(resolution, dict):
        raise _reject("resolution_not_an_object")

    for key in resolution:
        if key not in _ALLOWED_RESOLUTION_KEYS:
            raise _reject("unknown_resolution_key", str(key))

    if "nextPort" in resolution and resolution["nextPort"] is not None:
        next_port = resolution["nextPort"]
        if not isinstance(next_port, str) or len(next_port) == 0 or next_port == RESERVED_ERROR_HANDLE:
            raise _reject("next_port_invalid")

    if "outcome" in resolution and resolution["outcome"] is not None:
        if not _is_valid_outcome(resolution["outcome"]):
            raise _reject("outcome_invalid")

    if node_id not in known_nodes:
        raise _reject("unknown_node", node_id)

    state = waits.get(node_id)
    if state is not None and state.get("status") == "resolved":
        raise _reject("already_delivered", node_id)
    if state is None:
        raise _reject("not_waiting", node_id)
