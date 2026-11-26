"""Unit tests for core graph execution, templates, redaction, profiles, verdicts, and JSON Schemas."""

from __future__ import annotations

from typing import Any

import jsonschema
import pytest
from jsonschema import Draft202012Validator
from temporalio.exceptions import ApplicationError

from workflowbuilder_temporal import (
    CONTRACT_SCHEMAS,
    REDACTED,
    InMemoryExecutionStore,
    NodeExecutionError,
    PermanentNodeExecutionError,
    SequencedEventEmitter,
    TransientNodeExecutionError,
    assert_node_activity_profiles,
    clamp_to_summary_bytes,
    evaluate_decision_branches,
    export_contract_json_schemas,
    extract_deepest_error,
    is_port_routed,
    js_object_keys,
    map_executor_error,
    redact_sensitive,
    resolve_node_activity_options,
    resolve_template,
    run_graph,
    snapshot_to_definition,
    validate_verdict,
)


def _make_emitter(store: InMemoryExecutionStore) -> SequencedEventEmitter:
    return SequencedEventEmitter(
        emit_fn=store.emit_execution_event,
        update_status_fn=store.update_execution_status,
    )


class _CallableRunner:
    def __init__(self, handler: Any, await_res: Any = None) -> None:
        self._handler = handler
        if await_res is not None:
            self.await_resolution = await_res

    async def execute_node(self, node: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
        import inspect

        res = self._handler(node, context)
        return await res if inspect.isawaitable(res) else res


def test_json_schemas_are_valid_draft_2020_12_and_validate_contracts() -> None:
    schemas = export_contract_json_schemas()
    assert set(schemas.keys()) == set(CONTRACT_SCHEMAS.keys())
    assert len(schemas) == 8

    for name, schema in schemas.items():
        Draft202012Validator.check_schema(schema)
        assert schema["title"] == name

    valid_input = {
        "workflowId": "wf-1",
        "executionId": "exec-1",
        "definition": {
            "workflowId": "wf-1",
            "nodes": [{"id": "n1", "type": "trigger", "config": {}, "role": "start"}],
            "edges": [],
        },
        "triggerPayload": {"orderId": 10},
        "variables": {},
        "global": {},
    }
    jsonschema.validate(instance=valid_input, schema=schemas["WorkflowExecutionInput"])

    jsonschema.validate(instance={"waiting": True}, schema=schemas["NodeExecutionResult"])
    jsonschema.validate(
        instance={"output": {"ok": True}, "nextPort": "branch-a"},
        schema=schemas["NodeExecutionResult"],
    )

    jsonschema.validate(
        instance={
            "nodeId": "gate-1",
            "resolution": {
                "output": {"approved": True},
                "outcome": {"value": "approved", "resolvedBy": "human"},
            },
        },
        schema=schemas["ResolveNodeUpdateInput"],
    )
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(
            instance={"nodeId": "gate-1", "resolution": {"nextPort": "errorRoute"}},
            schema=schemas["ResolveNodeUpdateInput"],
        )

    jsonschema.validate(instance={}, schema=schemas["ResolveNodeResult"])
    jsonschema.validate(
        instance={"error": {"code": "node_not_waiting", "message": "not waiting"}},
        schema=schemas["ResolveNodeResult"],
    )


def test_resolve_template_strict_safe_default_and_errors() -> None:
    ctx = {
        "nodeOutputs": {"writer-1": {"response": "Hello", "meta": {"tokens": 42}}},
        "triggerPayload": {"customer": {"name": "Ada"}},
        "variables": {"env": "prod"},
        "global": {"company": "Synergy"},
    }

    assert (
        resolve_template(
            "{{nodes.writer-1.response}} {{trigger.customer.name}} ({{variables.env}}/{{global.company}})",
            ctx,
        )
        == "Hello Ada (prod/Synergy)"
    )
    assert resolve_template("Count={{nodes.writer-1.meta}}", ctx) == 'Count={"tokens":42}'
    assert resolve_template("Optional={{nodes.missing.field?}}", ctx) == "Optional="
    assert (
        resolve_template("Fallback={{nodes.missing.field | default:'tbd } ok'}}", ctx)
        == "Fallback=tbd } ok"
    )
    # Non-namespace braces stay untouched
    assert resolve_template("Plain {{x}} and {{}}", ctx) == "Plain {{x}} and {{}}"

    with pytest.raises(PermanentNodeExecutionError) as malformed:
        resolve_template("{{nodes.foo?bar}}", ctx)
    assert malformed.value.code == "template_malformed"

    with pytest.raises(PermanentNodeExecutionError) as missing:
        resolve_template("{{nodes.missing.value}}", ctx)
    assert missing.value.code == "template_unresolved"

    with pytest.raises(PermanentNodeExecutionError) as bad_ns:
        resolve_template("{{secret_ns.key}}", ctx)
    assert bad_ns.value.code == "template_unresolved"


def test_redact_sensitive_copy_on_write_and_key_precision() -> None:
    original = {
        "apiKey": "sk-live-secret",
        "access_token": "tok-123",
        "Authorization": "Bearer xyz",
        "maxTokens": 2048,
        "tokenizer": "cl100k",
        "author": "Alice",
        "nested": [{"db_password": "pw", "safe": 1}],
    }
    redacted = redact_sensitive(original)

    assert original["apiKey"] == "sk-live-secret"
    assert redacted["apiKey"] == REDACTED
    assert redacted["access_token"] == REDACTED
    assert redacted["Authorization"] == REDACTED
    assert redacted["maxTokens"] == 2048
    assert redacted["tokenizer"] == "cl100k"
    assert redacted["author"] == "Alice"
    assert redacted["nested"][0]["db_password"] == REDACTED
    assert redacted["nested"][0]["safe"] == 1


def test_activity_profiles_validation_and_utf8_summary_clamping() -> None:
    valid = {"llm": {"startToCloseTimeout": "1.5h", "retry": {"maximumAttempts": 3}}}
    assert_node_activity_profiles(valid)

    opts = resolve_node_activity_options(
        {"id": "n1", "type": "llm", "label": "  Summarize\n  customer   ticket  ", "config": {}},
        valid,
    )
    assert opts == {
        "startToCloseTimeout": "1.5h",
        "retry": {"maximumAttempts": 3},
        "summary": "Summarize customer ticket",
    }

    # Multi-byte UTF-8 emoji (4 bytes each) never splits mid-codepoint at 300 bytes
    long_emoji_label = "🔥" * 100
    clamped = clamp_to_summary_bytes(long_emoji_label)
    assert len(clamped.encode("utf-8")) == 300
    assert clamped == "🔥" * 75

    for invalid_timeout in ["0s", "-5m", "1e3s", "10weeks"]:
        with pytest.raises(TypeError, match="startToCloseTimeout"):
            assert_node_activity_profiles(
                {"bad": {"startToCloseTimeout": invalid_timeout, "retry": {"maximumAttempts": 1}}}
            )

    with pytest.raises(TypeError, match="maximumAttempts"):
        assert_node_activity_profiles(
            {"bad": {"startToCloseTimeout": "10s", "retry": {"maximumAttempts": 0}}}
        )

    with pytest.raises(TypeError, match="unknown key"):
        assert_node_activity_profiles(
            {
                "bad": {
                    "startToCloseTimeout": "10s",
                    "retry": {"maximumAttempts": 1},
                    "extra": True,
                }
            }
        )


def test_validate_verdict_matches_all_upstream_rejection_codes() -> None:
    known = {"gate", "after"}

    def _code_for(payload: Any, waits: dict[str, dict[str, Any]]) -> str:
        with pytest.raises(ApplicationError) as exc_info:
            validate_verdict(payload, known, waits)
        assert exc_info.value.non_retryable is True
        return str(exc_info.value.type)

    assert _code_for(None, {}) == "verdict_malformed"
    assert _code_for({"nodeId": "", "resolution": {}}, {}) == "verdict_malformed"
    assert _code_for({"nodeId": "gate", "resolution": []}, {}) == "verdict_malformed"
    assert _code_for({"nodeId": "gate", "resolution": {"bogus": 1}}, {}) == "verdict_malformed"
    assert (
        _code_for({"nodeId": "gate", "resolution": {"nextPort": "errorRoute"}}, {})
        == "verdict_malformed"
    )
    assert (
        _code_for({"nodeId": "gate", "resolution": {"outcome": {"value": "ok"}}}, {})
        == "verdict_malformed"
    )
    assert _code_for({"nodeId": "missing", "resolution": {"output": 1}}, {}) == "verdict_for_unknown_node"
    assert _code_for({"nodeId": "after", "resolution": {"output": 1}}, {}) == "node_not_waiting"
    assert (
        _code_for(
            {"nodeId": "gate", "resolution": {"output": 2}},
            {"gate": {"status": "resolved", "resolution": {"output": 1}}},
        )
        == "verdict_already_delivered"
    )

    # Valid waiting verdict passes cleanly
    validate_verdict(
        {
            "nodeId": "gate",
            "resolution": {
                "output": {"approved": True},
                "nextPort": "approved_port",
                "outcome": {"value": "approved", "resolvedBy": "human"},
            },
        },
        known,
        {"gate": {"status": "waiting"}},
    )


def test_error_envelope_and_bounded_cyclic_cause_extraction() -> None:
    perm = PermanentNodeExecutionError("bad_api_key", "401 Invalid API key")
    mapped_perm = map_executor_error(perm, attempt=1)
    assert isinstance(mapped_perm, ApplicationError)
    assert mapped_perm.non_retryable is True
    assert extract_deepest_error(mapped_perm) == {
        "message": "401 Invalid API key",
        "code": "bad_api_key",
        "attempt": 1,
    }

    trans = TransientNodeExecutionError("rate_limited", "429 Too Many Requests")
    mapped_trans = map_executor_error(trans, attempt=2)
    assert isinstance(mapped_trans, ApplicationError)
    assert mapped_trans.non_retryable is False
    assert extract_deepest_error(mapped_trans) == {
        "message": "429 Too Many Requests",
        "code": "rate_limited",
        "attempt": 2,
    }

    # Cyclic cause chain terminates cleanly at MAX_CAUSE_DEPTH=16
    err_a = NodeExecutionError("cycle_code", "outer")
    err_b = RuntimeError("inner deepest reason")
    err_a.__cause__ = err_b
    err_b.__cause__ = err_a
    extracted = extract_deepest_error(err_a)
    assert extracted["code"] == "cycle_code"
    assert extracted["message"] in ("outer", "inner deepest reason")


def test_port_routing_and_js_object_keys_parity() -> None:
    assert is_port_routed(None, None) is True
    assert is_port_routed(None, "branch-a") is True
    assert is_port_routed(None, "errorRoute") is False
    assert is_port_routed("branch-a", "branch-a") is True
    assert is_port_routed("branch-a", "branch-b") is False
    assert is_port_routed("errorRoute", "errorRoute") is True
    assert is_port_routed("errorRoute", "branch-a") is False

    # Integer-like node IDs sort ascending ahead of non-index keys just like JS Object.keys
    ordered = js_object_keys({"S": 1, "10": 2, "2": 3, "A": 4, "0": 5})
    assert ordered == ["0", "2", "10", "S", "A"]


async def test_run_graph_start_validation_and_stall_detection() -> None:
    store = InMemoryExecutionStore()
    runner = _CallableRunner(lambda _n, _c: {"output": "ok"})

    # Missing start node
    out_no_start = await run_graph(
        {
            "workflowId": "wf",
            "executionId": "ex-no-start",
            "definition": {
                "workflowId": "wf",
                "nodes": [{"id": "n1", "type": "action", "config": {}}],
                "edges": [],
            },
            "triggerPayload": {},
            "variables": {},
            "global": {},
        },
        runner,
        _make_emitter(store),
    )
    assert out_no_start["status"] == "failed"
    assert "no start node" in out_no_start["error"]["message"]

    # Disconnected cycle alongside valid start -> stall detection
    out_stall = await run_graph(
        {
            "workflowId": "wf",
            "executionId": "ex-stall",
            "definition": {
                "workflowId": "wf",
                "nodes": [
                    {"id": "S", "type": "trigger", "config": {}, "role": "start"},
                    {"id": "C1", "type": "action", "config": {}},
                    {"id": "C2", "type": "action", "config": {}},
                ],
                "edges": [
                    {"id": "e1", "sourceNodeId": "C1", "targetNodeId": "C2"},
                    {"id": "e2", "sourceNodeId": "C2", "targetNodeId": "C1"},
                ],
            },
            "triggerPayload": {},
            "variables": {},
            "global": {},
        },
        runner,
        _make_emitter(store),
    )
    assert out_stall["status"] == "failed"
    assert "Workflow stalled: nodes never became ready: C1, C2" in out_stall["error"]["message"]


async def test_run_graph_error_policies_dead_ends_and_skip_reasons() -> None:
    store = InMemoryExecutionStore()

    async def _exec(node: dict[str, Any], _ctx: dict[str, Any]) -> dict[str, Any]:
        nid = node["id"]
        if nid == "S":
            return {"output": {"ok": True}}
        if nid == "risky":
            raise PermanentNodeExecutionError("boom", "Service unavailable")
        if nid == "recover":
            return {"output": {"recovered": True}, "nextPort": "unwired_port"}
        return {"output": {"ran": nid}}

    outcome = await run_graph(
        {
            "workflowId": "wf-err",
            "executionId": "ex-err-route",
            "definition": {
                "workflowId": "wf-err",
                "nodes": [
                    {"id": "S", "type": "trigger", "config": {"apiKey": "secret-123"}, "role": "start"},
                    {"id": "risky", "type": "action", "config": {}, "errorPolicy": "errorRoute"},
                    {"id": "normal_after", "type": "action", "config": {}},
                    {"id": "downstream_after", "type": "action", "config": {}},
                    {"id": "recover", "type": "action", "config": {}},
                ],
                "edges": [
                    {"id": "e1", "sourceNodeId": "S", "targetNodeId": "risky"},
                    {"id": "e2", "sourceNodeId": "risky", "targetNodeId": "normal_after", "sourceHandle": "ok"},
                    {"id": "e3", "sourceNodeId": "normal_after", "targetNodeId": "downstream_after"},
                    {
                        "id": "e4",
                        "sourceNodeId": "risky",
                        "targetNodeId": "recover",
                        "sourceHandle": "errorRoute",
                    },
                ],
            },
            "triggerPayload": {},
            "variables": {},
            "global": {},
        },
        _CallableRunner(_exec),
        _make_emitter(store),
    )

    assert outcome == {
        "status": "incomplete",
        "deadEnds": [{"nodeId": "recover", "port": "unwired_port"}],
    }
    events = store.events["ex-err-route"]
    # Verify sequence numbers are dense 1..N
    assert [e["sequence"] for e in events] == list(range(1, len(events) + 1))
    # Verify start node config secret was redacted in emitted event history
    started_s = next(e for e in events if e["type"] == "node_started" and e.get("nodeId") == "S")
    assert started_s["payload"]["config"]["apiKey"] == REDACTED
    # Verify skip reasons distinguish direct branch prune vs downstream upstream_skipped
    skips = {e["nodeId"]: e["payload"]["reason"] for e in events if e["type"] == "node_skipped"}
    assert skips == {
        "normal_after": "branch_not_taken",
        "downstream_after": "upstream_skipped",
    }
    assert store.statuses["ex-err-route"]["status"] == "incomplete"


def test_snapshot_to_definition_and_decision_branch_evaluation() -> None:
    sample_snapshot = {
        "nodes": [
            {
                "id": "trigger-1",
                "data": {"type": "trigger", "isStartNode": True, "properties": {"label": "Start"}},
            },
            {
                "id": "decision-1",
                "data": {
                    "type": "decision",
                    "properties": {
                        "label": "Needs review?",
                        "decisionBranches": [
                            {
                                "id": "b-review",
                                "sourceHandle": "source:inner:review",
                                "conditions": [
                                    {
                                        "x": "{{nodes.trigger-1.amount}}",
                                        "comparisonOperator": "isGreaterThan",
                                        "y": "100",
                                        "logicalOperator": "AND",
                                    }
                                ],
                            },
                            {
                                "id": "b-other",
                                "sourceHandle": "source:inner:otherwise",
                                "conditions": [],
                            },
                        ],
                    },
                },
            },
        ],
        "edges": [
            {
                "id": "e1",
                "source": "trigger-1",
                "target": "decision-1",
                "sourceHandle": "source",
            }
        ],
    }

    defn = snapshot_to_definition(sample_snapshot, "wf-sample", {"trigger", "decision"})
    assert defn["nodes"][0]["role"] == "start"
    assert defn["nodes"][0]["label"] == "Start"
    branches = defn["nodes"][1]["config"]["decisionBranches"]

    high_ctx = {"nodeOutputs": {"trigger-1": {"amount": 250}}, "triggerPayload": {}, "variables": {}, "global": {}}
    low_ctx = {"nodeOutputs": {"trigger-1": {"amount": 40}}, "triggerPayload": {}, "variables": {}, "global": {}}
    assert evaluate_decision_branches(branches, high_ctx) == "source:inner:review"
    assert evaluate_decision_branches(branches, low_ctx) == "source:inner:otherwise"


def test_resolve_start_node_rejects_multiple_starts_incoming_edges_and_orphans() -> None:
    from workflowbuilder_temporal import resolve_start_node

    node, err = resolve_start_node(
        [
            {"id": "s1", "type": "t", "config": {}, "role": "start"},
            {"id": "s2", "type": "t", "config": {}, "role": "start"},
        ],
        {"s1": 0, "s2": 0},
    )
    assert node is None and err is not None and "2 start nodes" in err

    node2, err2 = resolve_start_node(
        [{"id": "s1", "type": "t", "config": {}, "role": "start"}],
        {"s1": 1},
    )
    assert node2 is None and err2 is not None and "incoming edges" in err2

    node3, err3 = resolve_start_node(
        [
            {"id": "s1", "type": "t", "config": {}, "role": "start"},
            {"id": "orphan-1", "type": "t", "config": {}},
        ],
        {"s1": 0, "orphan-1": 0},
    )
    assert node3 is None and err3 is not None and "orphaned nodes" in err3


async def test_run_graph_continue_error_policy_absorbs_error_into_downstream_outputs() -> None:
    store = InMemoryExecutionStore()
    seen_downstream: dict[str, Any] = {}

    async def _exec(node: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
        if node["id"] == "S":
            return {"output": {"ready": True}}
        if node["id"] == "flaky":
            raise PermanentNodeExecutionError("upstream_400", "Optional enrichment failed")
        seen_downstream.update(ctx["nodeOutputs"])
        return {"output": {"handled": True}}

    outcome = await run_graph(
        {
            "workflowId": "wf-cont",
            "executionId": "ex-cont",
            "definition": {
                "workflowId": "wf-cont",
                "nodes": [
                    {"id": "S", "type": "t", "config": {}, "role": "start"},
                    {"id": "flaky", "type": "t", "config": {}, "errorPolicy": "continue"},
                    {"id": "after", "type": "t", "config": {}},
                ],
                "edges": [
                    {"id": "e1", "sourceNodeId": "S", "targetNodeId": "flaky"},
                    {"id": "e2", "sourceNodeId": "flaky", "targetNodeId": "after"},
                ],
            },
            "triggerPayload": {},
            "variables": {},
            "global": {},
        },
        _CallableRunner(_exec),
        _make_emitter(store),
    )

    assert outcome == {"status": "completed"}
    assert seen_downstream["flaky"] == {
        "error": {"message": "Optional enrichment failed", "code": "upstream_400"}
    }


async def test_sequenced_event_emitter_survives_failed_write_without_poisoning_chain() -> None:
    recorded: list[tuple[int, str]] = []

    async def _flaky_emit(_exec_id: str, seq: int, event_type: str, _payload: Any, _nid: str | None) -> None:
        if seq == 2:
            raise RuntimeError("transient db blip")
        recorded.append((seq, event_type))

    async def _noop_status(
        _exec_id: str, _st: str, _err: str | None, _out: dict[str, str] | None
    ) -> None:
        return None

    emitter = SequencedEventEmitter(_flaky_emit, _noop_status)
    await emitter.emit_event("ex-1", "execution_started")
    with pytest.raises(RuntimeError, match="transient db blip"):
        await emitter.emit_event("ex-1", "node_started")
    await emitter.emit_event("ex-1", "execution_completed")

    assert recorded == [(1, "execution_started"), (3, "execution_completed")]


async def test_in_memory_store_deduplicates_sequence_and_preserves_terminal_status() -> None:
    store = InMemoryExecutionStore()
    await store.emit_execution_event("ex-idemp", 1, "execution_started", {"workflowId": "w"})
    await store.emit_execution_event("ex-idemp", 1, "execution_started", {"workflowId": "w"})
    assert len(store.events["ex-idemp"]) == 1

    await store.update_execution_status("ex-idemp", "running")
    await store.update_execution_status("ex-idemp", "completed", None, {"value": "ok", "resolvedBy": "sys"})
    # Late advisory write or late cancel must not clobber terminal 'completed'
    await store.update_execution_status("ex-idemp", "waiting")
    await store.update_execution_status("ex-idemp", "cancelled")
    assert store.statuses["ex-idemp"]["status"] == "completed"
    assert store.statuses["ex-idemp"]["outcome"] == {"value": "ok", "resolvedBy": "sys"}


def test_workflow_builder_plugin_warns_on_profile_without_matching_executor(caplog: Any) -> None:
    import logging

    from workflowbuilder_temporal import WorkflowBuilderPlugin

    store = InMemoryExecutionStore()
    with caplog.at_level(logging.WARNING):
        plugin = WorkflowBuilderPlugin(
            executors={"trigger": lambda _n, _c: {"output": {}}},
            store=store,
            node_activity_profiles={
                "typo_node_type": {"startToCloseTimeout": "15s", "retry": {"maximumAttempts": 2}},
            },
        )
    assert plugin.task_queue == "workflow-execution"
    assert any("typo_node_type" in rec.message for rec in caplog.records)
