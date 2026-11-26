# workflowbuilder-temporal-py

Clean-room Python 3.10+ counterpart of [`@workflowbuilder/temporal`](https://github.com/synergycodes/workflowbuilder/tree/main/packages/temporal) for the official **Temporal Python SDK (`temporalio`)**, addressing [synergycodes/workflowbuilder#268](https://github.com/synergycodes/workflowbuilder/issues/268).

Run Workflow Builder diagrams natively on a Python Temporal worker — without running a separate Node.js runtime — while preserving **100% wire-level compatibility** with the Workflow Builder editor, run view, and reference backend (`runWorkflow`, `executeNode`, `emitEvent`, `updateStatus`, and `resolveNode` Workflow Updates). Also exports Draft 2020-12 JSON Schemas for all cross-language contracts.

---

## Parity Matrix vs. `@workflowbuilder/temporal`

| Contract Surface | `@workflowbuilder/temporal` (TS) | `workflowbuilder_temporal` (Python) |
| :--- | :--- | :--- |
| **Workflow & Task Queue** | `runWorkflow` on `workflow-execution` (`execution-<id>`) | `@workflow.defn(name="runWorkflow")` on `workflow-execution` (`execution-<id>`) |
| **Worker Activities** | `executeNode`, `emitEvent`, `updateStatus` | `@activity.defn` `executeNode`, `emitEvent`, `updateStatus` via `create_activities()` / `WorkflowBuilderPlugin` |
| **Durable Pause & Verdict Update** | `defineUpdate('resolveNode')` + `validateVerdict` (`verdict_malformed`, `verdict_for_unknown_node`, `node_not_waiting`, `verdict_already_delivered`) | `@workflow.update(name="resolveNode")` + `@resolve_node.validator` raising non-retryable `ApplicationError` with identical codes & messages |
| **Client Submission & Verdict API** | `TemporalWorkflowEngine` (`submit`, `cancel`, `resolveNode` -> `run_not_found` / `delivery_timeout`) | `TemporalWorkflowEngine` (`submit`, `cancel`, `resolve_node` -> identical `ResolveNodeResult` union) |
| **Wave Scheduler & Error Policies** | Topological `Promise.all` waves, `fail` / `continue` / `errorRoute`, `deadEnds`, `outcome`, `visibleNodeIds` | `asyncio.gather` waves, identical BFS dead-branch `node_skipped` (`branch_not_taken`, `error_route_not_taken`, `upstream_skipped`), ECMAScript-identical `visibleNodeIds` ordering |
| **Replay & Redaction Guards** | `patched('wb-running-status-at-start')`, copy-on-write `SENSITIVE_KEY_RULES`, `wbNodeError: 1` envelope | `workflow.patched('wb-running-status-at-start')`, copy-on-write `redact_sensitive()`, `wbNodeError: 1` `ApplicationError` details |
| **Templates & Editor Snapshots** | `resolveTemplate` (`{{nodes.x}}`, `?`, `\| default:'…'`), `snapshotToDefinition`, `decisionBranches` | `resolve_template()`, `snapshot_to_definition()`, `evaluate_decision_branches()` |
| **Cross-Language JSON Schemas** | Requested in `#268` Priority #2 | `CONTRACT_SCHEMAS` / `export_contract_json_schemas()` (8 JSON Schema Draft 2020-12 documents) |

---

## Quick Start

### 1. Run a Python Temporal Worker

```python
import asyncio
from temporalio.client import Client
from temporalio.worker import Worker
from workflowbuilder_temporal import (
    InMemoryExecutionStore,
    WorkflowBuilderPlugin,
    evaluate_decision_branches,
    resolve_template,
)


async def trigger_executor(node: dict, context: dict) -> dict:
    return {"output": dict(context["triggerPayload"])}


async def action_executor(node: dict, context: dict) -> dict:
    msg = resolve_template(node["config"].get("message", ""), context)
    return {"output": {"message": msg}}


async def decision_executor(node: dict, context: dict) -> dict:
    branches = node["config"].get("decisionBranches", [])
    chosen_handle = evaluate_decision_branches(branches, context)
    return {"output": {"branch": chosen_handle}, "nextPort": chosen_handle}


async def main() -> None:
    client = await Client.connect("localhost:7233")
    store = InMemoryExecutionStore()

    plugin = WorkflowBuilderPlugin(
        executors={
            "trigger": trigger_executor,
            "action": action_executor,
            "decision": decision_executor,
        },
        store=store,
        node_activity_profiles={
            "action": {"startToCloseTimeout": "2m", "retry": {"maximumAttempts": 3}},
        },
    )

    worker = Worker(
        client,
        task_queue=plugin.task_queue,
        workflows=plugin.workflows,
        activities=plugin.activities,
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
```

### 2. Submit Diagrams & Deliver Human-in-the-Loop Verdicts

```python
from workflowbuilder_temporal import TemporalWorkflowEngine, snapshot_to_definition

engine = TemporalWorkflowEngine(client)

definition = snapshot_to_definition(diagram_json, workflow_id="wf-order-review")
await engine.submit({
    "workflowId": "wf-order-review",
    "executionId": "exec-001",
    "definition": definition,
    "triggerPayload": {"amount": 250},
    "variables": {},
    "global": {},
})

# Deliver a verdict to a parked human-approval node via Temporal Workflow Update:
res = await engine.resolve_node(
    execution_id="exec-001",
    node_id="approval-1",
    resolution={
        "output": {"approved": True},
        "nextPort": "source:inner:approved",
        "outcome": {"value": "approved", "resolvedBy": "human"},
    },
)
assert "error" not in res
```

### 3. Export Language-Neutral JSON Schema Contracts (Draft 2020-12)

```python
from workflowbuilder_temporal import export_contract_json_schemas

schemas = export_contract_json_schemas()
# Keys: WorkflowDefinition, WorkflowExecutionInput, ExecuteNodeInput,
#       NodeExecutionResult, ResolveNodeUpdateInput, ResolveNodeResult,
#       ExecutionEvent, ExecutionStatusTransition
```

---

## Development & Verification

Requires **Python >= 3.10**.

```bash
pip install -e ".[dev]"
ruff check src tests
PYTHONDONTWRITEBYTECODE=1 python -B -m pytest -q -p no:cacheprovider
```

## License

MIT © 2026 [Khoa Phan](https://khoaphan.dev/services/?ref=gh-workflowbuilder-py)
