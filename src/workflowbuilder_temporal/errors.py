"""Structured node execution errors and bounded cause-chain extraction."""

from __future__ import annotations

from typing import Any, Final, Literal

NodeErrorClassification = Literal["permanent", "transient"]

MAX_CAUSE_DEPTH: Final[int] = 16


class NodeExecutionError(Exception):
    """Structured error carrying a machine-readable `code` forwarded to `node_failed` events."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code: str = code


class PermanentNodeExecutionError(NodeExecutionError):
    """Non-retryable node failure (400, malformed template, invalid configuration)."""

    classification: NodeErrorClassification = "permanent"


class TransientNodeExecutionError(NodeExecutionError):
    """Retryable node failure (network timeout, HTTP 429/5xx) bounded by the activity profile."""

    classification: NodeErrorClassification = "transient"


def classify_node_error(error: BaseException) -> NodeErrorClassification | None:
    """Classify an exception by shape (`code` + `classification`), matching TypeScript semantics."""
    code = getattr(error, "code", None)
    classification = getattr(error, "classification", None)
    if not isinstance(code, str):
        return None
    if classification in ("permanent", "transient"):
        return classification  # type: ignore[return-value]
    return None


def make_node_error_envelope(
    classification: NodeErrorClassification,
    code: str,
    attempt: int,
) -> dict[str, Any]:
    """Build the versioned `wbNodeError: 1` wire envelope stored in `ApplicationError.details`."""
    return {
        "wbNodeError": 1,
        "classification": classification,
        "code": code,
        "attempt": attempt,
    }


def read_node_error_envelope(error: BaseException) -> dict[str, Any] | None:
    """Extract `wbNodeError: 1` from `error.details` if present and valid."""
    details = getattr(error, "details", None)
    if not isinstance(details, (list, tuple)) or len(details) == 0:
        return None
    candidate = details[0]
    if not isinstance(candidate, dict):
        return None
    if candidate.get("wbNodeError") != 1:
        return None
    classification = candidate.get("classification")
    code = candidate.get("code")
    attempt = candidate.get("attempt")
    if classification not in ("permanent", "transient"):
        return None
    if not isinstance(code, str) or isinstance(attempt, bool) or not isinstance(attempt, int):
        return None
    return {
        "wbNodeError": 1,
        "classification": classification,
        "code": code,
        "attempt": attempt,
    }


def extract_deepest_error(error: BaseException) -> dict[str, Any]:
    """
    Walk `__cause__` / `cause` up to `MAX_CAUSE_DEPTH` (16) to surface the deepest
    non-empty message while retaining the outermost structured `code` and `attempt`
    from `NodeExecutionError` or a `wbNodeError: 1` envelope.
    """
    current: Any = error
    message = ""
    code: str | None = None
    attempt: int | None = None

    for _ in range(MAX_CAUSE_DEPTH):
        if not isinstance(current, BaseException):
            break
        raw_msg = getattr(current, "message", None)
        if not isinstance(raw_msg, str) or raw_msg == "":
            raw_msg = str(current)
        if raw_msg != "":
            message = raw_msg

        if code is None and isinstance(current, NodeExecutionError):
            code = current.code

        if attempt is None:
            envelope = read_node_error_envelope(current)
            if envelope is not None:
                if code is None:
                    code = envelope["code"]
                attempt = envelope["attempt"]

        next_cause = getattr(current, "__cause__", None) or getattr(current, "cause", None)
        if next_cause is None or next_cause is current:
            break
        current = next_cause

    if not isinstance(current, BaseException) and current is not None and str(current) != "":
        message = str(current)

    result: dict[str, Any] = {"message": message}
    if code is not None:
        result["code"] = code
    if attempt is not None:
        result["attempt"] = attempt
    return result
