"""Language-neutral JSON Schema Draft 2020-12 contracts requested in `synergycodes/workflowbuilder#268`."""

from __future__ import annotations

from typing import Any, Final

from .constants import (
    NODE_ERROR_POLICIES,
    RESOLVE_NODE_REJECTIONS,
    TERMINAL_EXECUTION_EVENT_TYPES,
    TERMINAL_EXECUTION_STATUSES,
)

SCHEMA_DRAFT_URI: Final[str] = "https://json-schema.org/draft/2020-12/schema"

EXECUTION_OUTCOME_SCHEMA: Final[dict[str, Any]] = {
    "type": "object",
    "properties": {
        "value": {"type": "string", "minLength": 1},
        "resolvedBy": {"type": "string", "minLength": 1},
    },
    "required": ["value", "resolvedBy"],
    "additionalProperties": False,
}

BASE_NODE_SCHEMA: Final[dict[str, Any]] = {
    "type": "object",
    "properties": {
        "id": {"type": "string", "minLength": 1},
        "type": {"type": "string", "minLength": 1},
        "config": {},
        "label": {"type": "string"},
        "errorPolicy": {"type": "string", "enum": list(NODE_ERROR_POLICIES)},
        "decisionRequest": {"type": "object"},
        "role": {"type": "string", "const": "start"},
    },
    "required": ["id", "type", "config"],
    "additionalProperties": False,
}

WORKFLOW_EDGE_SCHEMA: Final[dict[str, Any]] = {
    "type": "object",
    "properties": {
        "id": {"type": "string", "minLength": 1},
        "sourceNodeId": {"type": "string", "minLength": 1},
        "targetNodeId": {"type": "string", "minLength": 1},
        "sourceHandle": {"type": "string"},
    },
    "required": ["id", "sourceNodeId", "targetNodeId"],
    "additionalProperties": False,
}

WORKFLOW_DEFINITION_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/workflow-definition.schema.json",
    "title": "WorkflowDefinition",
    "type": "object",
    "properties": {
        "workflowId": {"type": "string", "minLength": 1},
        "nodes": {"type": "array", "items": BASE_NODE_SCHEMA},
        "edges": {"type": "array", "items": WORKFLOW_EDGE_SCHEMA},
    },
    "required": ["workflowId", "nodes", "edges"],
    "additionalProperties": False,
}

WORKFLOW_EXECUTION_INPUT_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/workflow-execution-input.schema.json",
    "title": "WorkflowExecutionInput",
    "type": "object",
    "properties": {
        "workflowId": {"type": "string", "minLength": 1},
        "executionId": {"type": "string", "minLength": 1},
        "definition": {
            "type": "object",
            "properties": WORKFLOW_DEFINITION_SCHEMA["properties"],
            "required": WORKFLOW_DEFINITION_SCHEMA["required"],
            "additionalProperties": False,
        },
        "triggerPayload": {"type": "object"},
        "variables": {"type": "object"},
        "global": {"type": "object"},
    },
    "required": ["workflowId", "executionId", "definition", "triggerPayload", "variables", "global"],
    "additionalProperties": False,
}

EXECUTE_NODE_INPUT_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/execute-node-input.schema.json",
    "title": "ExecuteNodeInput",
    "type": "object",
    "properties": {
        "node": BASE_NODE_SCHEMA,
        "context": {
            "type": "object",
            "properties": {
                "workflowId": {"type": "string", "minLength": 1},
                "executionId": {"type": "string", "minLength": 1},
                "triggerPayload": {"type": "object"},
                "nodeOutputs": {"type": "object"},
                "variables": {"type": "object"},
                "global": {"type": "object"},
            },
            "required": ["workflowId", "executionId", "triggerPayload", "nodeOutputs", "variables", "global"],
            "additionalProperties": False,
        },
    },
    "required": ["node", "context"],
    "additionalProperties": False,
}

COMPLETED_NODE_EXECUTION_SCHEMA: Final[dict[str, Any]] = {
    "type": "object",
    "properties": {
        "output": {},
        "nextPort": {
            "type": "string",
            "minLength": 1,
            "not": {"const": "errorRoute"},
        },
        "outcome": EXECUTION_OUTCOME_SCHEMA,
    },
    "additionalProperties": False,
}

NODE_EXECUTION_RESULT_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/node-execution-result.schema.json",
    "title": "NodeExecutionResult",
    "oneOf": [
        {
            "type": "object",
            "properties": {"waiting": {"const": True}},
            "required": ["waiting"],
            "additionalProperties": False,
        },
        {
            "type": "object",
            "properties": {
                "output": {},
                "nextPort": {"type": "string"},
                "outcome": EXECUTION_OUTCOME_SCHEMA,
                "waiting": {"not": {"const": True}},
            },
            "required": ["output"],
            "additionalProperties": False,
        },
    ],
}

RESOLVE_NODE_UPDATE_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/resolve-node-update.schema.json",
    "title": "ResolveNodeUpdateInput",
    "type": "object",
    "properties": {
        "nodeId": {"type": "string", "minLength": 1},
        "resolution": COMPLETED_NODE_EXECUTION_SCHEMA,
    },
    "required": ["nodeId", "resolution"],
    "additionalProperties": False,
}

RESOLVE_NODE_RESULT_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/resolve-node-result.schema.json",
    "title": "ResolveNodeResult",
    "oneOf": [
        {
            "type": "object",
            "maxProperties": 0,
        },
        {
            "type": "object",
            "properties": {
                "error": {
                    "type": "object",
                    "properties": {
                        "code": {"type": "string", "enum": list(RESOLVE_NODE_REJECTIONS)},
                        "message": {"type": "string", "minLength": 1},
                    },
                    "required": ["code", "message"],
                    "additionalProperties": False,
                },
            },
            "required": ["error"],
            "additionalProperties": False,
        },
    ],
}

EXECUTION_EVENT_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/execution-event.schema.json",
    "title": "ExecutionEvent",
    "type": "object",
    "properties": {
        "executionId": {"type": "string", "minLength": 1},
        "sequence": {"type": "integer", "minimum": 1},
        "type": {
            "type": "string",
            "enum": [
                "execution_started",
                "node_started",
                "node_waiting",
                "node_completed",
                "node_failed",
                "node_skipped",
                "branch_spawned",
                "branches_joined",
                *TERMINAL_EXECUTION_EVENT_TYPES,
            ],
        },
        "payload": {},
        "nodeId": {"type": ["string", "null"]},
    },
    "required": ["executionId", "sequence", "type"],
    "additionalProperties": False,
}

EXECUTION_STATUS_TRANSITION_SCHEMA: Final[dict[str, Any]] = {
    "$schema": SCHEMA_DRAFT_URI,
    "$id": "https://workflowbuilder.io/schemas/temporal/execution-status-transition.schema.json",
    "title": "ExecutionStatusTransition",
    "type": "object",
    "properties": {
        "executionId": {"type": "string", "minLength": 1},
        "status": {
            "type": "string",
            "enum": ["pending", "running", "waiting", "cancelling", *TERMINAL_EXECUTION_STATUSES],
        },
        "errorMessage": {"type": ["string", "null"]},
        "outcome": {
            "oneOf": [
                {"type": "null"},
                EXECUTION_OUTCOME_SCHEMA,
            ],
        },
    },
    "required": ["executionId", "status"],
    "additionalProperties": False,
}

CONTRACT_SCHEMAS: Final[dict[str, dict[str, Any]]] = {
    "WorkflowDefinition": WORKFLOW_DEFINITION_SCHEMA,
    "WorkflowExecutionInput": WORKFLOW_EXECUTION_INPUT_SCHEMA,
    "ExecuteNodeInput": EXECUTE_NODE_INPUT_SCHEMA,
    "NodeExecutionResult": NODE_EXECUTION_RESULT_SCHEMA,
    "ResolveNodeUpdateInput": RESOLVE_NODE_UPDATE_SCHEMA,
    "ResolveNodeResult": RESOLVE_NODE_RESULT_SCHEMA,
    "ExecutionEvent": EXECUTION_EVENT_SCHEMA,
    "ExecutionStatusTransition": EXECUTION_STATUS_TRANSITION_SCHEMA,
}


def export_contract_json_schemas() -> dict[str, dict[str, Any]]:
    """Return a shallow copy of all 8 Draft 2020-12 cross-language contract schemas."""
    return dict(CONTRACT_SCHEMAS)
