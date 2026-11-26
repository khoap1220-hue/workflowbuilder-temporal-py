"""Per-node-type activity timeout/retry profile validation and UTF-8 summary clamping."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import timedelta
from types import MappingProxyType
from typing import Any, Final

DURATION_PATTERN = re.compile(r"^(\d+(?:\.\d+)?)(ms|s|m|h|d)$")
UNIT_MS: Final[dict[str, float]] = {
    "ms": 1.0,
    "s": 1_000.0,
    "m": 60_000.0,
    "h": 3_600_000.0,
    "d": 86_400_000.0,
}

MIN_DURATION_MS: Final[float] = 0.000_001
MAX_DURATION_MS: Final[float] = 315_576_000_000.0 * 1_000.0
MAX_RETRY_ATTEMPTS: Final[int] = 2_147_483_647
MAX_SUMMARY_BYTES: Final[int] = 300

PROFILE_KEYS: Final[frozenset[str]] = frozenset({"startToCloseTimeout", "retry"})
RETRY_KEYS: Final[frozenset[str]] = frozenset({"maximumAttempts"})

DEFAULT_NODE_ACTIVITY_PROFILE: Final[Mapping[str, Any]] = MappingProxyType(
    {
        "startToCloseTimeout": "10m",
        "retry": MappingProxyType({"maximumAttempts": 2}),
    }
)

DEFAULT_DATABASE_ACTIVITY_PROFILE: Final[Mapping[str, Any]] = MappingProxyType(
    {
        "startToCloseTimeout": "30s",
        "retry": MappingProxyType({"maximumAttempts": 5}),
    }
)


def is_duration_string(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    match = DURATION_PATTERN.match(value)
    if match is None:
        return False
    milliseconds = float(match.group(1)) * UNIT_MS[match.group(2)]
    return MIN_DURATION_MS <= milliseconds <= MAX_DURATION_MS


def parse_duration_timedelta(duration_str: str) -> timedelta:
    """Convert a validated duration literal (`'30s'`, `'10m'`, `'1.5h'`) into a `timedelta`."""
    match = DURATION_PATTERN.match(duration_str)
    if match is None or not is_duration_string(duration_str):
        raise TypeError(f"Invalid duration string: {duration_str!r}")
    milliseconds = float(match.group(1)) * UNIT_MS[match.group(2)]
    return timedelta(milliseconds=milliseconds)


def _assert_no_unknown_keys(path: str, value: Mapping[str, Any], allowed: frozenset[str]) -> None:
    unknown = [k for k in value if k not in allowed]
    if not unknown:
        return
    noun = "key" if len(unknown) == 1 else "keys"
    rendered = ", ".join(json.dumps(k) for k in unknown)
    raise TypeError(
        f"{path} has unknown {noun} {rendered}. "
        "A profile carries startToCloseTimeout and retry.maximumAttempts, nothing else."
    )


def _assert_activity_profile(node_type: str, profile: Any) -> None:
    path = f"nodeActivityProfiles[{json.dumps(node_type)}]"
    if not isinstance(profile, Mapping) or not is_duration_string(profile.get("startToCloseTimeout")):
        got = profile.get("startToCloseTimeout") if isinstance(profile, Mapping) else None
        raise TypeError(
            f"{path}.startToCloseTimeout must be a number followed by ms, s, m, h or d, "
            "such as '30s', '10m' or '1.5h', and must fit a protobuf Duration: "
            "no shorter than one nanosecond ('0.000001ms') and no longer than '3652500d'. "
            f"Got {json.dumps(got)}."
        )

    retry = profile.get("retry")
    attempts = retry.get("maximumAttempts") if isinstance(retry, Mapping) else None
    if (
        isinstance(attempts, bool)
        or not isinstance(attempts, int)
        or attempts < 1
        or attempts > MAX_RETRY_ATTEMPTS
    ):
        raise TypeError(
            f"{path}.retry.maximumAttempts must be a positive integer no greater than "
            f"{MAX_RETRY_ATTEMPTS}, got {json.dumps(attempts)}."
        )

    _assert_no_unknown_keys(path, profile, PROFILE_KEYS)
    _assert_no_unknown_keys(f"{path}.retry", retry, RETRY_KEYS)


def assert_node_activity_profiles(profiles: Mapping[str, Any]) -> None:
    """Validate every entry in `node_activity_profiles`, raising `TypeError` on invalid shapes."""
    if not isinstance(profiles, Mapping):
        raise TypeError("nodeActivityProfiles must be a mapping of nodeType -> ActivityProfile")
    for node_type, profile in profiles.items():
        _assert_activity_profile(str(node_type), profile)


def freeze_node_activity_profiles(profiles: Mapping[str, Any]) -> Mapping[str, Any]:
    """Validate and return an immutable snapshot of `node_activity_profiles`."""
    assert_node_activity_profiles(profiles)
    frozen_entries: dict[str, Any] = {}
    for node_type, profile in profiles.items():
        frozen_entries[str(node_type)] = MappingProxyType(
            {
                "startToCloseTimeout": profile["startToCloseTimeout"],
                "retry": MappingProxyType({"maximumAttempts": profile["retry"]["maximumAttempts"]}),
            }
        )
    return MappingProxyType(frozen_entries)


def clamp_to_summary_bytes(text: str) -> str:
    """Clamp `text` to at most 300 UTF-8 bytes without splitting multi-byte code points."""
    encoded = text.encode("utf-8")
    if len(encoded) <= MAX_SUMMARY_BYTES:
        return text
    total = 0
    chars: list[str] = []
    for ch in text:
        ch_len = len(ch.encode("utf-8"))
        if total + ch_len > MAX_SUMMARY_BYTES:
            break
        total += ch_len
        chars.append(ch)
    return "".join(chars)


def resolve_from_validated_profiles(
    node: Mapping[str, Any],
    profiles: Mapping[str, Any],
) -> dict[str, Any]:
    node_type = str(node.get("type", ""))
    profile = profiles[node_type] if node_type in profiles else DEFAULT_NODE_ACTIVITY_PROFILE
    options: dict[str, Any] = {
        "startToCloseTimeout": profile["startToCloseTimeout"],
        "retry": {"maximumAttempts": profile["retry"]["maximumAttempts"]},
    }
    raw_label = node.get("label")
    label = raw_label if isinstance(raw_label, str) else ""
    normalized_label = re.sub(r"\s+", " ", label).strip()
    summary = clamp_to_summary_bytes(normalized_label).rstrip()
    if summary != "":
        options["summary"] = summary
    return options


def resolve_node_activity_options(
    node: Mapping[str, Any],
    profiles: Mapping[str, Any],
) -> dict[str, Any]:
    """Public helper validating `profiles` and returning `{ startToCloseTimeout, retry, summary? }`."""
    assert_node_activity_profiles(profiles)
    return resolve_from_validated_profiles(node, profiles)


def find_profiles_without_executor(
    profiles: Mapping[str, Any],
    executors: Mapping[str, Any],
) -> list[str]:
    return [node_type for node_type in profiles if node_type not in executors]
