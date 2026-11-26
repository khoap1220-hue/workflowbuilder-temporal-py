"""Two-stage `{{namespace.path}}` template resolver matching `@workflow-builder/execution-core`."""

from __future__ import annotations

import json
import re
from typing import Any

from .errors import PermanentNodeExecutionError

OUTER_TEMPLATE_REGEX = re.compile(r"\{\{\s*\w+\.(?:[^}]|\}(?!\}))*\}\}")
PARSE_REGEX = re.compile(
    r"^\{\{\s*(?P<namespace>\w+)\.(?P<path>[\w.-]+?)\s*"
    r"(?:(?P<safe>\?)|\|\s*default\s*:\s*'(?P<default>[^']*)')?\s*\}\}$"
)

_MISSING = object()


def resolve_template(template: str, context: dict[str, Any]) -> str:
    """
    Resolve `{{namespace.path}}` expressions against an `ExecutionContext` dict.

    Supports:
    - `{{nodes.x.response}}` -> strict (`PermanentNodeExecutionError("template_unresolved")` if missing)
    - `{{nodes.x.response?}}` -> safe-navigation (`""` when missing)
    - `{{nodes.x.response | default:'fallback'}}` -> custom fallback string when missing
    """

    def _replace(match_obj: re.Match[str]) -> str:
        raw_token = match_obj.group(0)
        parsed = PARSE_REGEX.match(raw_token)
        if parsed is None:
            raise PermanentNodeExecutionError(
                "template_malformed",
                f"Malformed template reference: {raw_token}",
            )

        namespace = parsed.group("namespace")
        path = parsed.group("path")
        safe = parsed.group("safe")
        default_val = parsed.group("default")

        source = _resolve_namespace(namespace, context, raw_token)
        value = _get_nested_value(source, path)

        if value is _MISSING:
            if safe == "?":
                return ""
            if default_val is not None:
                return default_val
            raise PermanentNodeExecutionError(
                "template_unresolved",
                f"Unresolved template reference: {raw_token}",
            )

        if isinstance(value, str):
            return value
        return json.dumps(value, separators=(",", ":"))

    return OUTER_TEMPLATE_REGEX.sub(_replace, template)


def _resolve_namespace(namespace: str, context: dict[str, Any], raw_token: str) -> Any:
    if namespace == "nodes":
        return context.get("nodeOutputs", {})
    if namespace == "trigger":
        return context.get("triggerPayload", {})
    if namespace == "variables":
        return context.get("variables", {})
    if namespace == "global":
        return context.get("global", {})
    raise PermanentNodeExecutionError(
        "template_unresolved",
        f'Unresolved template reference: {raw_token} (unknown namespace "{namespace}")',
    )


def _get_nested_value(source: Any, path: str) -> Any:
    current = source
    for key in path.split("."):
        if not isinstance(current, dict) or key not in current:
            return _MISSING
        current = current[key]
    return current
