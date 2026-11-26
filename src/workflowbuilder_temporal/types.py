"""Edge routing, React Flow snapshot conversion, and decision branch helpers."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from .constants import NODE_ERROR_POLICIES, RESERVED_ERROR_HANDLE
from .templates import resolve_template


def is_port_routed(next_port: str | None, source_handle: str | None) -> bool:
    """
    Exact port-routing predicate shared with `@workflow-builder/types/workflow-execution/edge-routing`.

    - When `next_port == "errorRoute"`, ONLY edges with `source_handle == "errorRoute"` fire.
    - Otherwise `"errorRoute"` edges are pruned, and an edge fires when `!next_port` or
      `source_handle == next_port`.
    """
    is_error_edge = source_handle == RESERVED_ERROR_HANDLE
    if next_port == RESERVED_ERROR_HANDLE:
        return is_error_edge
    if is_error_edge:
        return False
    return (not next_port) or (source_handle == next_port)


def snapshot_to_definition(
    snapshot: Mapping[str, Any],
    workflow_id: str,
    supported_node_types: set[str] | frozenset[str] | None = None,
) -> dict[str, Any]:
    """
    Convert a React Flow Workflow Builder editor snapshot (`{ nodes, edges }`) into
    the canonical `WorkflowDefinition` (`{ workflowId, nodes, edges }`) expected by `runWorkflow`.
    """
    raw_nodes = snapshot.get("nodes", [])
    raw_edges = snapshot.get("edges", [])
    if not isinstance(raw_nodes, list) or not isinstance(raw_edges, list):
        raise ValueError("Diagram snapshot must contain 'nodes' and 'edges' lists.")

    nodes: list[dict[str, Any]] = []
    for raw_node in raw_nodes:
        data = raw_node.get("data") or {}
        node_type = data.get("type")
        if not isinstance(node_type, str) or not node_type:
            raise ValueError(f"Snapshot node {raw_node.get('id')!r} is missing data.type.")
        if supported_node_types is not None and node_type not in supported_node_types:
            allowed = ", ".join(sorted(supported_node_types))
            raise ValueError(
                f'Unknown node type "{node_type}". This worker has executors for: {allowed}.'
            )

        props = dict(data.get("properties") or {})
        label = props.pop("label", None)
        error_policy = props.pop("errorPolicy", None)
        decision_request = props.pop("decisionRequest", None)
        props.pop("errors", None)

        converted: dict[str, Any] = {
            "id": str(raw_node["id"]),
            "type": node_type,
            "config": props,
        }
        if isinstance(label, str) and label.strip():
            converted["label"] = label.strip()
        if error_policy in NODE_ERROR_POLICIES:
            converted["errorPolicy"] = error_policy
        if decision_request is not None:
            converted["decisionRequest"] = decision_request
        if data.get("isStartNode") is True:
            converted["role"] = "start"
        nodes.append(converted)

    start_nodes = [n for n in nodes if n.get("role") == "start"]
    if len(start_nodes) == 0:
        raise ValueError("The diagram has no start node. Add a trigger node from the Nodes Library.")
    if len(start_nodes) > 1:
        ids = ", ".join(n["id"] for n in start_nodes)
        raise ValueError(f"The diagram has {len(start_nodes)} start nodes, but exactly one is allowed: {ids}.")

    edges: list[dict[str, Any]] = []
    for raw_edge in raw_edges:
        edge_def: dict[str, Any] = {
            "id": str(raw_edge["id"]),
            "sourceNodeId": str(raw_edge["source"]),
            "targetNodeId": str(raw_edge["target"]),
        }
        source_handle = raw_edge.get("sourceHandle")
        if isinstance(source_handle, str) and source_handle != "":
            edge_def["sourceHandle"] = source_handle
        edges.append(edge_def)

    return {
        "workflowId": workflow_id,
        "nodes": nodes,
        "edges": edges,
    }


def evaluate_decision_branches(
    branches: list[Mapping[str, Any]],
    context: dict[str, Any],
) -> str | None:
    """
    Evaluate Workflow Builder `decisionBranches` (`isEqual`, `isNotEqual`, `isGreaterThan`,
    `isLessThan`, `isGreaterOrEqual`, `isLessOrEqual`, `contains`, `isEmpty`, `isNotEmpty`)
    and return the first matching branch's `sourceHandle` (falling back to an empty-conditions
    `Otherwise` branch if present).
    """
    fallback_handle: str | None = None
    for branch in branches:
        conditions = branch.get("conditions") or []
        handle = branch.get("sourceHandle")
        if not conditions:
            if fallback_handle is None and isinstance(handle, str) and handle:
                fallback_handle = handle
            continue

        if _evaluate_condition_group(conditions, context):
            return str(handle) if isinstance(handle, str) and handle else None

    return fallback_handle


def _evaluate_condition_group(conditions: list[Mapping[str, Any]], context: dict[str, Any]) -> bool:
    accumulator: bool | None = None
    pending_logic = "AND"
    for cond in conditions:
        raw_x = str(cond.get("x", ""))
        raw_y = str(cond.get("y", ""))
        op = str(cond.get("comparisonOperator", "isEqual"))
        resolved_x = resolve_template(raw_x, context)
        resolved_y = resolve_template(raw_y, context)
        matched = _compare_values(resolved_x, op, resolved_y)
        if accumulator is None:
            accumulator = matched
        elif pending_logic == "OR":
            accumulator = accumulator or matched
        else:
            accumulator = accumulator and matched
        pending_logic = str(cond.get("logicalOperator", "AND")).upper()
    return bool(accumulator)


def _to_float(val: str) -> float | None:
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


_NUMERIC_OPS: dict[str, Callable[[float, float], bool]] = {
    "isGreaterThan": lambda a, b: a > b,
    "isLessThan": lambda a, b: a < b,
    "isGreaterOrEqual": lambda a, b: a >= b,
    "isLessOrEqual": lambda a, b: a <= b,
}


def _compare_values(left: str, operator: str, right: str) -> bool:
    if operator == "isEmpty":
        return left.strip() == ""
    if operator == "isNotEmpty":
        return left.strip() != ""
    if operator == "contains":
        return right in left

    num_left = _to_float(left)
    num_right = _to_float(right)
    if operator in _NUMERIC_OPS:
        if num_left is None or num_right is None:
            return False
        return _NUMERIC_OPS[operator](num_left, num_right)

    if operator == "isEqual":
        if num_left is not None and num_right is not None:
            return num_left == num_right
        return left == right
    if operator == "isNotEqual":
        if num_left is not None and num_right is not None:
            return num_left != num_right
        return left != right

    raise ValueError(f"Unsupported comparisonOperator: {operator!r}")
