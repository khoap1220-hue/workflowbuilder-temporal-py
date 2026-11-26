"""End-to-end Temporal Python SDK tests using `WorkflowEnvironment.start_time_skipping()`."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from workflowbuilder_temporal import (
    InMemoryExecutionStore,
    PermanentNodeExecutionError,
    TemporalWorkflowEngine,
    TransientNodeExecutionError,
    WorkflowBuilderPlugin,
    evaluate_decision_branches,
    execution_workflow_id,
    resolve_template,
    snapshot_to_definition,
)

UPSTREAM_SAMPLE_DIAGRAM_JSON = """
{
  "nodes": [
    {
      "id": "trigger-1",
      "type": "node",
      "position": { "x": 80, "y": 200 },
      "data": {
        "type": "trigger",
        "isStartNode": true,
        "properties": { "label": "New request" }
      }
    },
    {
      "id": "action-1",
      "type": "node",
      "position": { "x": 440, "y": 200 },
      "data": {
        "type": "action",
        "properties": {
          "label": "Send email",
          "message": "Received amount={{trigger.amount}}",
          "simulateOutage": true
        }
      }
    },
    {
      "id": "decision-1",
      "type": "decision-node",
      "position": { "x": 800, "y": 120 },
      "data": {
        "type": "decision",
        "properties": {
          "label": "Needs review?",
          "decisionBranches": [
            {
              "id": "branch-review",
              "sourceHandle": "source:inner:review",
              "conditions": [
                {
                  "x": "{{nodes.trigger-1.amount}}",
                  "comparisonOperator": "isGreaterThan",
                  "y": "100",
                  "logicalOperator": "AND"
                }
              ]
            },
            {
              "id": "branch-otherwise",
              "sourceHandle": "source:inner:otherwise",
              "conditions": []
            }
          ]
        }
      }
    },
    {
      "id": "action-2",
      "type": "node",
      "position": { "x": 1200, "y": 40 },
      "data": {
        "type": "action",
        "properties": {
          "label": "Escalate to a human",
          "message": "Flagged for manual review",
          "simulateOutage": false
        }
      }
    },
    {
      "id": "action-3",
      "type": "node",
      "position": { "x": 1200, "y": 360 },
      "data": {
        "type": "action",
        "properties": {
          "label": "Auto-approve",
          "message": "Approved automatically",
          "simulateOutage": false
        }
      }
    }
  ],
  "edges": [
    { "id": "e1", "source": "trigger-1", "target": "action-1" },
    { "id": "e2", "source": "action-1", "target": "decision-1" },
    {
      "id": "e3",
      "source": "decision-1",
      "sourceHandle": "source:inner:review",
      "target": "action-2"
    },
    {
      "id": "e4",
      "source": "decision-1",
      "sourceHandle": "source:inner:otherwise",
      "target": "action-3"
    }
  ]
}
"""


@pytest.fixture(scope="module")
async def temporal_env():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        yield env


async def test_temporal_e2e_sample_diagram_with_transient_retry_and_branching(
    temporal_env: WorkflowEnvironment,
) -> None:
    store = InMemoryExecutionStore()
    outage_attempts = {"count": 0}

    async def exec_trigger(_node: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
        return {"output": dict(ctx["triggerPayload"])}

    async def exec_action(node: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
        cfg = node["config"]
        if cfg.get("simulateOutage") and outage_attempts["count"] == 0:
            outage_attempts["count"] += 1
            raise TransientNodeExecutionError("smtp_503", "Temporary SMTP outage")
        rendered = resolve_template(str(cfg.get("message", "")), ctx)
        return {"output": {"sent": rendered}}

    async def exec_decision(node: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
        branches = node["config"].get("decisionBranches", [])
        handle = evaluate_decision_branches(branches, ctx)
        return {"output": {"selected": handle}, "nextPort": handle}

    task_queue = "wb-test-sample-diagram"
    plugin = WorkflowBuilderPlugin(
        executors={"trigger": exec_trigger, "action": exec_action, "decision": exec_decision},
        store=store,
        task_queue=task_queue,
        node_activity_profiles={
            "action": {"startToCloseTimeout": "30s", "retry": {"maximumAttempts": 2}},
        },
    )
    engine = TemporalWorkflowEngine(temporal_env.client, task_queue=task_queue)

    snapshot = json.loads(UPSTREAM_SAMPLE_DIAGRAM_JSON)
    definition = snapshot_to_definition(snapshot, "wf-sample-1", {"trigger", "action", "decision"})

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=plugin.workflows,
        activities=plugin.activities,
    ):
        await engine.submit(
            {
                "workflowId": "wf-sample-1",
                "executionId": "exec-high-amount",
                "definition": definition,
                "triggerPayload": {"amount": 250},
                "variables": {},
                "global": {},
            }
        )
        handle = temporal_env.client.get_workflow_handle(execution_workflow_id("exec-high-amount"))
        await handle.result()

    assert outage_attempts["count"] == 1
    assert store.statuses["exec-high-amount"]["status"] == "completed"
    completed_nodes = [
        e["nodeId"]
        for e in store.events["exec-high-amount"]
        if e["type"] == "node_completed"
    ]
    assert completed_nodes == ["trigger-1", "action-1", "decision-1", "action-2"]
    skipped_nodes = [
        (e["nodeId"], e["payload"]["reason"])
        for e in store.events["exec-high-amount"]
        if e["type"] == "node_skipped"
    ]
    assert skipped_nodes == [("action-3", "branch_not_taken")]


async def test_temporal_e2e_parallel_wave_and_integer_visible_node_ids(
    temporal_env: WorkflowEnvironment,
) -> None:
    store = InMemoryExecutionStore()

    async def exec_node(node: dict[str, Any], _ctx: dict[str, Any]) -> dict[str, Any]:
        return {"output": f"out-{node['id']}"}

    task_queue = "wb-test-parallel-wave"
    plugin = WorkflowBuilderPlugin(
        executors={"step": exec_node},
        store=store,
        task_queue=task_queue,
    )
    engine = TemporalWorkflowEngine(temporal_env.client, task_queue=task_queue)

    definition = {
        "workflowId": "wf-wave",
        "nodes": [
            {"id": "S", "type": "step", "config": {}, "role": "start"},
            {"id": "10", "type": "step", "config": {}},
            {"id": "2", "type": "step", "config": {}},
            {"id": "J", "type": "step", "config": {}},
        ],
        "edges": [
            {"id": "e1", "sourceNodeId": "S", "targetNodeId": "10"},
            {"id": "e2", "sourceNodeId": "S", "targetNodeId": "2"},
            {"id": "e3", "sourceNodeId": "10", "targetNodeId": "J"},
            {"id": "e4", "sourceNodeId": "2", "targetNodeId": "J"},
        ],
    }

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=plugin.workflows,
        activities=plugin.activities,
    ):
        await engine.submit(
            {
                "workflowId": "wf-wave",
                "executionId": "exec-wave-1",
                "definition": definition,
                "triggerPayload": {},
                "variables": {},
                "global": {},
            }
        )
        await temporal_env.client.get_workflow_handle(execution_workflow_id("exec-wave-1")).result()

    j_started = next(
        e
        for e in store.events["exec-wave-1"]
        if e["type"] == "node_started" and e.get("nodeId") == "J"
    )
    assert j_started["payload"]["visibleNodeIds"] == ["2", "10", "S"]


async def test_temporal_e2e_durable_pause_resolve_node_update_and_rejections(
    temporal_env: WorkflowEnvironment,
) -> None:
    store = InMemoryExecutionStore()

    async def exec_start(_n: dict[str, Any], _c: dict[str, Any]) -> dict[str, Any]:
        return {"output": {"proposal": "refund_500"}}

    async def exec_approval(_n: dict[str, Any], _c: dict[str, Any]) -> dict[str, Any]:
        return {"waiting": True}

    async def exec_finish(_n: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
        return {"output": {"settled": ctx["nodeOutputs"]["gate-1"]}}

    task_queue = "wb-test-durable-pause"
    plugin = WorkflowBuilderPlugin(
        executors={"start": exec_start, "approval": exec_approval, "finish": exec_finish},
        store=store,
        task_queue=task_queue,
    )
    engine = TemporalWorkflowEngine(temporal_env.client, task_queue=task_queue)

    definition = {
        "workflowId": "wf-pause",
        "nodes": [
            {"id": "S", "type": "start", "config": {}, "role": "start"},
            {"id": "gate-1", "type": "approval", "config": {}},
            {"id": "done", "type": "finish", "config": {}},
        ],
        "edges": [
            {"id": "e1", "sourceNodeId": "S", "targetNodeId": "gate-1"},
            {"id": "e2", "sourceNodeId": "gate-1", "targetNodeId": "done", "sourceHandle": "approve"},
        ],
    }

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=plugin.workflows,
        activities=plugin.activities,
    ):
        # Missing run returns run_not_found without raising
        not_found = await engine.resolve_node(
            execution_id="does-not-exist",
            node_id="gate-1",
            resolution={"output": True},
        )
        assert not_found["error"]["code"] == "run_not_found"

        await engine.submit(
            {
                "workflowId": "wf-pause",
                "executionId": "exec-pause-1",
                "definition": definition,
                "triggerPayload": {},
                "variables": {},
                "global": {},
            }
        )

        # Wait until store records advisory 'waiting' status
        for _ in range(80):
            if store.statuses.get("exec-pause-1", {}).get("status") == "waiting":
                break
            await asyncio.sleep(0.05)
        assert store.statuses["exec-pause-1"]["status"] == "waiting"

        # Validator rejections leave the workflow running and cleanly return error codes
        bad_unknown = await engine.resolve_node(
            execution_id="exec-pause-1",
            node_id="no-such-node",
            resolution={"output": True},
        )
        assert bad_unknown["error"]["code"] == "verdict_for_unknown_node"

        bad_not_waiting = await engine.resolve_node(
            execution_id="exec-pause-1",
            node_id="done",
            resolution={"output": True},
        )
        assert bad_not_waiting["error"]["code"] == "node_not_waiting"

        bad_malformed = await engine.resolve_node(
            execution_id="exec-pause-1",
            node_id="gate-1",
            resolution={"nextPort": "errorRoute"},
        )
        assert bad_malformed["error"]["code"] == "verdict_malformed"

        # Deliver valid verdict with declared run outcome
        accepted = await engine.resolve_node(
            execution_id="exec-pause-1",
            node_id="gate-1",
            resolution={
                "output": {"approvedBy": "cfo"},
                "nextPort": "approve",
                "outcome": {"value": "approved", "resolvedBy": "human"},
            },
        )
        assert accepted == {}

        await temporal_env.client.get_workflow_handle(execution_workflow_id("exec-pause-1")).result()

    assert store.statuses["exec-pause-1"]["status"] == "completed"
    assert store.statuses["exec-pause-1"]["outcome"] == {
        "value": "approved",
        "resolvedBy": "human",
    }


async def test_temporal_e2e_permanent_failure_closes_workflow_as_failed_after_1_attempt(
    temporal_env: WorkflowEnvironment,
) -> None:
    store = InMemoryExecutionStore()
    calls = {"count": 0}

    async def exec_fail(_n: dict[str, Any], _c: dict[str, Any]) -> dict[str, Any]:
        calls["count"] += 1
        raise PermanentNodeExecutionError("invalid_prompt", "Prompt rejected with 400")

    task_queue = "wb-test-perm-fail"
    plugin = WorkflowBuilderPlugin(
        executors={"fail_step": exec_fail},
        store=store,
        task_queue=task_queue,
        node_activity_profiles={
            "fail_step": {"startToCloseTimeout": "30s", "retry": {"maximumAttempts": 4}},
        },
    )
    engine = TemporalWorkflowEngine(temporal_env.client, task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=plugin.workflows,
        activities=plugin.activities,
    ):
        await engine.submit(
            {
                "workflowId": "wf-fail",
                "executionId": "exec-perm-fail",
                "definition": {
                    "workflowId": "wf-fail",
                    "nodes": [{"id": "S", "type": "fail_step", "config": {}, "role": "start"}],
                    "edges": [],
                },
                "triggerPayload": {},
                "variables": {},
                "global": {},
            }
        )
        handle = temporal_env.client.get_workflow_handle(execution_workflow_id("exec-perm-fail"))
        with pytest.raises(WorkflowFailureError):
            await handle.result()

    # Permanent error must NOT retry even though maximumAttempts=4
    assert calls["count"] == 1
    assert store.statuses["exec-perm-fail"]["status"] == "failed"
    node_failed = next(
        e for e in store.events["exec-perm-fail"] if e["type"] == "node_failed"
    )
    assert node_failed["payload"]["error"] == {
        "message": "Prompt rejected with 400",
        "code": "invalid_prompt",
        "attempt": 1,
    }


async def test_temporal_e2e_cancellation_records_cancelled_event_and_is_idempotent(
    temporal_env: WorkflowEnvironment,
) -> None:
    store = InMemoryExecutionStore()

    async def exec_park(_n: dict[str, Any], _c: dict[str, Any]) -> dict[str, Any]:
        return {"waiting": True}

    task_queue = "wb-test-cancel"
    plugin = WorkflowBuilderPlugin(
        executors={"park": exec_park},
        store=store,
        task_queue=task_queue,
    )
    engine = TemporalWorkflowEngine(temporal_env.client, task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=plugin.workflows,
        activities=plugin.activities,
    ):
        # Cancelling unknown execution is a no-op
        await engine.cancel("non-existent-id")

        await engine.submit(
            {
                "workflowId": "wf-cancel",
                "executionId": "exec-cancel-1",
                "definition": {
                    "workflowId": "wf-cancel",
                    "nodes": [{"id": "S", "type": "park", "config": {}, "role": "start"}],
                    "edges": [],
                },
                "triggerPayload": {},
                "variables": {},
                "global": {},
            }
        )
        for _ in range(80):
            if store.statuses.get("exec-cancel-1", {}).get("status") == "waiting":
                break
            await asyncio.sleep(0.05)

        await engine.cancel("exec-cancel-1")
        handle = temporal_env.client.get_workflow_handle(execution_workflow_id("exec-cancel-1"))
        with pytest.raises(WorkflowFailureError):
            await handle.result()

    assert store.statuses["exec-cancel-1"]["status"] == "cancelled"
    assert store.events["exec-cancel-1"][-1]["type"] == "execution_cancelled"
    assert store.events["exec-cancel-1"][-1]["payload"] == {"reason": "user_request"}
