"""Deterministic topological wave runner matching `@workflow-builder/execution-core`."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Protocol

from .constants import PATCH_RUNNING_STATUS_AT_START, RESERVED_ERROR_HANDLE
from .errors import extract_deepest_error
from .redact import EventEmitterLike, with_redacted_payloads
from .types import is_port_routed


class ActivityRunnerPort(Protocol):
    async def execute_node(self, node: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]: ...


def js_object_keys(mapping: Mapping[str, Any]) -> list[str]:
    """
    Reproduce ECMAScript `Object.keys()` property order so `node_started.payload.visibleNodeIds`
    is byte-for-byte identical between TypeScript and Python workers even when node IDs are
    canonical array indices (`"0"`..`"4294967294"`).
    """
    int_keys: list[tuple[int, str]] = []
    str_keys: list[str] = []
    for key in mapping:
        if key.isdigit() and (key == "0" or not key.startswith("0")):
            val = int(key)
            if 0 <= val < 4_294_967_295:
                int_keys.append((val, key))
                continue
        str_keys.append(key)
    int_keys.sort(key=lambda pair: pair[0])
    return [k for _, k in int_keys] + str_keys


def resolve_start_node(
    nodes: list[dict[str, Any]],
    in_degree: Mapping[str, int],
) -> tuple[dict[str, Any] | None, str | None]:
    """Validate entry shape and return `(start_node, error_message)`."""
    start_nodes = [n for n in nodes if n.get("role") == "start"]
    if len(start_nodes) == 0:
        return None, "Workflow has no start node: exactly one node must be marked as the start node"
    if len(start_nodes) > 1:
        ids = ", ".join(str(n["id"]) for n in start_nodes)
        return None, f"Workflow has {len(start_nodes)} start nodes, but exactly one is allowed: {ids}"

    start_node = start_nodes[0]
    start_id = str(start_node["id"])
    if in_degree.get(start_id, 0) > 0:
        return None, f'Start node "{start_id}" has incoming edges: the start node must have none'

    orphans = [n for n in nodes if str(n["id"]) != start_id and in_degree.get(str(n["id"]), 0) == 0]
    if orphans:
        ids = ", ".join(str(n["id"]) for n in orphans)
        return None, f"Workflow has orphaned nodes (no incoming edge and not a start node): {ids}"

    return start_node, None


async def run_graph(
    execution_input: Mapping[str, Any],
    runner: Any,
    raw_events: EventEmitterLike,
    is_patched: Callable[[str], bool] = lambda _patch_id: True,
) -> dict[str, Any]:
    """
    Execute a Workflow Builder graph deterministically wave-by-wave.

    Returns one of:
    - `{"status": "completed"}` or `{"status": "completed", "outcome": {...}}`
    - `{"status": "incomplete", "deadEnds": [...]}`
    - `{"status": "failed", "error": {"message": ..., "code"?: ...}}`
    """
    events = with_redacted_payloads(raw_events)
    workflow_id = str(execution_input["workflowId"])
    execution_id = str(execution_input["executionId"])
    definition = execution_input["definition"]
    nodes: list[dict[str, Any]] = list(definition.get("nodes", []))
    edges: list[dict[str, Any]] = list(definition.get("edges", []))

    adjacency = _build_adjacency(nodes, edges)
    in_degree = _compute_in_degrees(nodes, edges)

    await events.emit_event(execution_id, "execution_started", {"workflowId": workflow_id})
    start_node, start_err = resolve_start_node(nodes, in_degree)
    if start_err is not None or start_node is None:
        return await _fail_execution(execution_id, events, {"message": start_err or "Invalid start node"})

    if is_patched(PATCH_RUNNING_STATUS_AT_START):
        await _set_advisory_status(events, execution_id, "running")

    pending_preds: dict[str, int] = dict(in_degree)
    live_incoming: dict[str, int] = {str(n["id"]): 0 for n in nodes}
    node_status: dict[str, str] = {str(n["id"]): "pending" for n in nodes}
    live_prune_kind: dict[str, str] = {}

    ready: list[dict[str, Any]] = [start_node]
    node_outputs: dict[str, Any] = {}
    dead_ends: list[dict[str, str]] = []
    outcome: dict[str, str] | None = None
    parked = {"count": 0}

    await_resolution_fn: Callable[[str], Awaitable[dict[str, Any]]] | None = getattr(
        runner, "await_resolution", None
    )

    while ready:
        ordered_visible = {k: node_outputs[k] for k in js_object_keys(node_outputs)}
        context: dict[str, Any] = {
            "workflowId": workflow_id,
            "executionId": execution_id,
            "triggerPayload": execution_input.get("triggerPayload", {}),
            "nodeOutputs": ordered_visible,
            "variables": execution_input.get("variables", {}),
            "global": execution_input.get("global", {}),
        }

        wave_results = await asyncio.gather(
            *[
                _run_single_node(
                    node=node,
                    context=context,
                    runner=runner,
                    await_resolution_fn=await_resolution_fn,
                    events=events,
                    execution_id=execution_id,
                    parked=parked,
                )
                for node in ready
            ]
        )

        fatal = next(
            (
                r
                for r in wave_results
                if r["failed"] and (r.get("abort") is True or _resolve_error_policy(r["node"]) == "fail")
            ),
            None,
        )

        newly_ready: list[dict[str, Any]] = []
        skipped: list[dict[str, str]] = []

        for res in wave_results:
            node = res["node"]
            node_id = str(node["id"])
            if res["failed"]:
                policy = _resolve_error_policy(node)
                if res.get("abort") is True or policy == "fail":
                    continue
                err_inner: dict[str, Any] = {"message": res["message"]}
                if res.get("code") is not None:
                    err_inner["code"] = res["code"]
                node_outputs[node_id] = {"error": err_inner}
                node_status[node_id] = "completed"
                next_port = RESERVED_ERROR_HANDLE if policy == "errorRoute" else None
                dead_end = _propagate(
                    root_id=node_id,
                    root_next_port=next_port,
                    root_source_live=True,
                    adjacency=adjacency,
                    pending_preds=pending_preds,
                    live_incoming=live_incoming,
                    node_status=node_status,
                    live_prune_kind=live_prune_kind,
                    out_ready=newly_ready,
                    out_skipped=skipped,
                )
                if dead_end is not None:
                    dead_ends.append(dead_end)
                continue

            node_outputs[node_id] = res.get("output")
            node_status[node_id] = "completed"
            dead_end = _propagate(
                root_id=node_id,
                root_next_port=res.get("nextPort"),
                root_source_live=True,
                adjacency=adjacency,
                pending_preds=pending_preds,
                live_incoming=live_incoming,
                node_status=node_status,
                live_prune_kind=live_prune_kind,
                out_ready=newly_ready,
                out_skipped=skipped,
            )
            declared = _declared_outcome(res.get("outcome"))
            if declared is not None:
                if outcome is None:
                    outcome = {**declared, "nodeId": node_id}
            elif dead_end is not None:
                dead_ends.append(dead_end)

        for skipped_node in skipped:
            try:
                await events.emit_event(
                    execution_id,
                    "node_skipped",
                    {"reason": skipped_node["reason"]},
                    skipped_node["id"],
                )
            except Exception:
                # Swallowed intentionally per execution-core contract: advisory skip event
                # must not abort an otherwise healthy run.
                pass

        if fatal is not None:
            err_obj: dict[str, Any] = {"message": fatal["message"]}
            if fatal.get("code") is not None:
                err_obj["code"] = fatal["code"]
            return await _fail_execution(execution_id, events, err_obj)

        ready = newly_ready

    stalled = [
        node_id
        for node_id, pending in pending_preds.items()
        if pending > 0 and node_status.get(node_id) == "pending"
    ]
    if stalled:
        msg = f"Workflow stalled: nodes never became ready: {', '.join(stalled)}"
        return await _fail_execution(execution_id, events, {"message": msg})

    if dead_ends:
        await events.emit_event(execution_id, "execution_incomplete", {"deadEnds": dead_ends})
        await events.update_status(execution_id, "incomplete")
        return {"status": "incomplete", "deadEnds": dead_ends}

    if outcome is None:
        await events.emit_event(execution_id, "execution_completed")
        await events.update_status(execution_id, "completed")
        return {"status": "completed"}

    await events.emit_event(execution_id, "execution_completed", {"outcome": outcome})
    await events.update_status(
        execution_id,
        "completed",
        None,
        {"value": outcome["value"], "resolvedBy": outcome["resolvedBy"]},
    )
    return {"status": "completed", "outcome": outcome}


async def _fail_execution(
    execution_id: str,
    events: EventEmitterLike,
    error: dict[str, Any],
) -> dict[str, Any]:
    payload: dict[str, Any] = {"message": error["message"]}
    if error.get("code") is not None:
        payload["code"] = error["code"]
    await events.emit_event(execution_id, "execution_failed", {"error": payload})
    await events.update_status(execution_id, "failed", error["message"])
    return {"status": "failed", "error": payload}


async def _run_single_node(
    node: dict[str, Any],
    context: dict[str, Any],
    runner: Any,
    await_resolution_fn: Callable[[str], Awaitable[dict[str, Any]]] | None,
    events: EventEmitterLike,
    execution_id: str,
    parked: dict[str, int],
) -> dict[str, Any]:
    node_id = str(node["id"])
    try:
        visible_node_ids = list(context["nodeOutputs"].keys())
        await events.emit_event(
            execution_id,
            "node_started",
            {"config": node.get("config"), "visibleNodeIds": visible_node_ids},
            node_id,
        )
        executed = await runner.execute_node(node, context)
        if isinstance(executed, dict) and executed.get("waiting") is True:
            if await_resolution_fn is None:
                return {
                    "node": node,
                    "message": (
                        f'Node "{node_id}" returned a waiting result, '
                        "but this engine adapter does not support waiting nodes"
                    ),
                    "code": "waiting_unsupported",
                    "failed": True,
                    "abort": True,
                }
            completed_res = await _park_until_resolved(
                await_resolution_fn=await_resolution_fn,
                node_id=node_id,
                events=events,
                execution_id=execution_id,
                parked=parked,
            )
        else:
            completed_res = executed if isinstance(executed, dict) else {"output": executed}

        next_port = completed_res.get("nextPort")
        completed_payload: dict[str, Any] = {"output": completed_res.get("output")}
        if isinstance(next_port, str) and next_port != "":
            completed_payload["nextPort"] = next_port
        else:
            next_port = None

        await events.emit_event(execution_id, "node_completed", completed_payload, node_id)
        return {
            "node": node,
            "output": completed_res.get("output"),
            "nextPort": next_port,
            "outcome": completed_res.get("outcome"),
            "failed": False,
        }
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        extracted = extract_deepest_error(exc)
        err_payload: dict[str, Any] = {"message": extracted["message"]}
        if "code" in extracted:
            err_payload["code"] = extracted["code"]
        if "attempt" in extracted:
            err_payload["attempt"] = extracted["attempt"]
        failed_payload: dict[str, Any] = {"error": err_payload}
        if _resolve_error_policy(node) == "errorRoute":
            failed_payload["nextPort"] = RESERVED_ERROR_HANDLE
        await events.emit_event(execution_id, "node_failed", failed_payload, node_id)
        return {
            "node": node,
            "message": extracted["message"],
            "code": extracted.get("code"),
            "failed": True,
        }


async def _park_until_resolved(
    await_resolution_fn: Callable[[str], Awaitable[dict[str, Any]]],
    node_id: str,
    events: EventEmitterLike,
    execution_id: str,
    parked: dict[str, int],
) -> dict[str, Any]:
    # Start task immediately so the wait state is registered before announcing `node_waiting`.
    resolution_task = asyncio.ensure_future(await_resolution_fn(node_id))
    try:
        await events.emit_event(execution_id, "node_waiting", None, node_id)
    except Exception:
        resolution_task.cancel()
        raise

    parked["count"] += 1
    try:
        if parked["count"] == 1:
            await _set_advisory_status(events, execution_id, "waiting")
        return await resolution_task
    finally:
        parked["count"] -= 1
        if parked["count"] == 0:
            await _set_advisory_status(events, execution_id, "running")


async def _set_advisory_status(events: EventEmitterLike, execution_id: str, status: str) -> None:
    try:
        await events.update_status(execution_id, status)
    except Exception:
        pass


def _propagate(
    root_id: str,
    root_next_port: str | None,
    root_source_live: bool,
    adjacency: Mapping[str, list[dict[str, Any]]],
    pending_preds: dict[str, int],
    live_incoming: dict[str, int],
    node_status: dict[str, str],
    live_prune_kind: dict[str, str],
    out_ready: list[dict[str, Any]],
    out_skipped: list[dict[str, str]],
) -> dict[str, str] | None:
    root_routed = any(
        root_source_live and is_port_routed(root_next_port, entry["sourceHandle"])
        for entry in adjacency.get(root_id, [])
    )

    queue: deque[tuple[str, str | None, bool]] = deque([(root_id, root_next_port, root_source_live)])
    while queue:
        from_id, next_port, source_live = queue.popleft()
        for entry in adjacency.get(from_id, []):
            target = entry["node"]
            target_id = str(target["id"])
            source_handle = entry["sourceHandle"]
            edge_live = source_live and is_port_routed(next_port, source_handle)
            pending_preds[target_id] = pending_preds.get(target_id, 0) - 1
            if edge_live:
                live_incoming[target_id] = live_incoming.get(target_id, 0) + 1
            elif source_live:
                kind = "error" if source_handle == RESERVED_ERROR_HANDLE else "branch"
                if live_prune_kind.get(target_id) != "branch":
                    live_prune_kind[target_id] = kind

            if pending_preds.get(target_id, 0) == 0 and node_status.get(target_id) == "pending":
                if live_incoming.get(target_id, 0) > 0:
                    out_ready.append(target)
                else:
                    node_status[target_id] = "skipped"
                    out_skipped.append(
                        {"id": target_id, "reason": _skip_reason(live_prune_kind.get(target_id))}
                    )
                    queue.append((target_id, None, False))

    if root_next_port and not root_routed:
        return {"nodeId": root_id, "port": root_next_port}
    return None


def _skip_reason(kind: str | None) -> str:
    if kind is None:
        return "upstream_skipped"
    return "error_route_not_taken" if kind == "error" else "branch_not_taken"


def _resolve_error_policy(node: Mapping[str, Any]) -> str:
    policy = node.get("errorPolicy")
    return policy if policy in ("fail", "continue", "errorRoute") else "fail"


def _declared_outcome(candidate: Any) -> dict[str, str] | None:
    if not isinstance(candidate, dict):
        return None
    val = candidate.get("value")
    by = candidate.get("resolvedBy")
    if isinstance(val, str) and val.strip() and isinstance(by, str) and by.strip():
        return {"value": val, "resolvedBy": by}
    return None


def _build_adjacency(
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    node_map = {str(n["id"]): n for n in nodes}
    adjacency: dict[str, list[dict[str, Any]]] = {}
    for edge in edges:
        target_id = str(edge.get("targetNodeId", ""))
        target_node = node_map.get(target_id)
        if target_node is None:
            continue
        source_id = str(edge.get("sourceNodeId", ""))
        adjacency.setdefault(source_id, []).append(
            {
                "node": target_node,
                "sourceHandle": edge.get("sourceHandle"),
            }
        )
    return adjacency


def _compute_in_degrees(
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
) -> dict[str, int]:
    in_degree = {str(n["id"]): 0 for n in nodes}
    for edge in edges:
        target_id = str(edge.get("targetNodeId", ""))
        if target_id in in_degree:
            in_degree[target_id] += 1
    return in_degree
