"""Structural validation for collab-gate/1 events."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from diploid_mesh.collab_gate.canon import SCHEMA, SHA256_RE, artifact_binding_errors

MAX_CLOCK_SKEW_SECONDS = 300

EVENT_TYPES = {
    "declare",
    "pass",
    "block",
    "comment",
    "validate",
    "amend",
    "reclassify",
    "rebut",
    "escalate",
    "operator-decision",
    "close",
}


SEAT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")


@dataclass(frozen=True)
class SeatPolicy:
    """Deployment-provided seat names for the otherwise generic gate tooling."""

    seats: frozenset[str]
    peer_seats: frozenset[str]
    operator_seat: str

    def __post_init__(self) -> None:
        if len(self.peer_seats) != 2:
            raise ValueError("collab-gate v0 is pairwise and requires exactly two peer seats")
        if not self.peer_seats <= self.seats:
            raise ValueError("peer seats must be members of seats")
        if self.operator_seat not in self.seats:
            raise ValueError("operator seat must be a member of seats")
        if self.operator_seat in self.peer_seats:
            raise ValueError("operator seat must be distinct from peer seats")
        invalid = sorted(seat for seat in self.seats if not SEAT_NAME_RE.fullmatch(seat))
        if invalid:
            raise ValueError(f"seat names must be lowercase lane-safe slugs: {invalid}")


DEFAULT_SEAT_POLICY = SeatPolicy(
    seats=frozenset({"seat-a", "seat-b", "operator"}),
    peer_seats=frozenset({"seat-a", "seat-b"}),
    operator_seat="operator",
)

INVOLVEMENTS = {"alone", "notify", "consult", "counter-seat", "joint"}
GATES = {
    "none",
    "before-push",
    "before-publication",
    "before-consequential-execution",
    "before-migration",
    "before-crossing",
}
PROTECTED_TRANSITIONS = GATES - {"none"}
TIMEOUT_MODES = {"yellow-proceed", "red-pause", "escalate-emil"}
UNCERTAINTIES = {"low", "medium", "high"}
RED_LINES = {
    "privacy",
    "public-contract",
    "continuity",
    "restart-wake",
    "wire-protocol",
    "shared-persona-contract",
    "shared-consumed-state",
    "costly-correction",
    "low-observability",
    "validation-rollback-needs-both-seats",
}
DECISIONS = {
    "risk-accepted",
    "arbitrated-proceed",
    "arbitrated-stop",
    "break-glass-override",
}
CLOSE_OUTCOMES = {"completed", "abandoned", "superseded"}
VALIDATE_RESULTS = {"pass", "fail"}
VALIDATION_ROLES = {"owner", "counterparty"}

COMMON_FIELDS = {"schema", "type", "id", "ts", "actor", "lane_parent_sha"}
DECLARE_FIELDS = COMMON_FIELDS | {
    "subject",
    "owner",
    "counterparty",
    "involvement",
    "gate",
    "red_lines",
    "materiality",
    "uncertainty",
    "artifact_refs",
    "artifact_binding",
    "respond_by",
    "timeout_mode",
    "urgent",
    "rollback_note",
    "repo",
    "branch",
    "base_sha",
    "plan_ref",
    "mesh_ref",
}
REVIEW_FIELDS = COMMON_FIELDS | {
    "artifact_binding",
    "independent_checks",
    "residual_risks",
    "nonblocking_notes",
}
BLOCK_FIELDS = REVIEW_FIELDS | {"red_line", "evidence", "minimal_falsifier"}
COMMENT_FIELDS = COMMON_FIELDS | {
    "note",
    "artifact_binding",
    "independent_checks",
    "residual_risks",
    "nonblocking_notes",
}
VALIDATE_FIELDS = COMMON_FIELDS | {
    "artifact_binding",
    "validation_role",
    "result",
    "independent_checks",
    "evidence_refs",
    "residual_risks",
}
CHANGE_FIELDS = COMMON_FIELDS | {"changes", "reason"}
REBUT_FIELDS = COMMON_FIELDS | {"responds_to", "evidence", "reason"}
ESCALATE_FIELDS = COMMON_FIELDS | {"question", "reason", "urgent"}
OPERATOR_FIELDS = COMMON_FIELDS | {
    "artifact_binding",
    "decision",
    "scope",
    "rationale",
    "expires_at",
    "non_expiring_rationale",
}
CLOSE_FIELDS = COMMON_FIELDS | {"outcome", "note"}

ALLOWED_FIELDS = {
    "declare": DECLARE_FIELDS,
    "pass": REVIEW_FIELDS,
    "block": BLOCK_FIELDS,
    "comment": COMMENT_FIELDS,
    "validate": VALIDATE_FIELDS,
    "amend": CHANGE_FIELDS,
    "reclassify": CHANGE_FIELDS,
    "rebut": REBUT_FIELDS,
    "escalate": ESCALATE_FIELDS,
    "operator-decision": OPERATOR_FIELDS,
    "close": CLOSE_FIELDS,
}

ID_RE = re.compile(r"^cg-(\d{4})-(\d{2})-(\d{2})-[^\s]+$")


def parse_z_timestamp(value: Any) -> datetime | None:
    """Parse the strict UTC-with-Z timestamp shape used by collab-gate."""
    if not isinstance(value, str) or not value.endswith("Z") or " " in value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(None):
        return None
    return parsed.astimezone(UTC)


def format_z_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def utc_now() -> datetime:
    return datetime.now(UTC)


def _nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _controlled_str(value: Any, controlled: frozenset[str] | set[str]) -> bool:
    return isinstance(value, str) and value in controlled


def _string_list(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _check_unknown_fields(event: dict[str, Any], event_type: str) -> list[str]:
    unknown = event.keys() - ALLOWED_FIELDS[event_type]
    if unknown:
        return [f"event has unknown fields for {event_type}: {sorted(unknown)}"]
    return []


def _require(event: dict[str, Any], fields: set[str], event_type: str) -> list[str]:
    missing = fields - event.keys()
    if missing:
        return [f"{event_type} missing required fields: {sorted(missing)}"]
    return []


def _validate_common(
    event: dict[str, Any],
    errors: list[str],
    now: datetime | None,
    seat_policy: SeatPolicy,
) -> None:
    if event.get("schema") != SCHEMA:
        errors.append(f"schema must be {SCHEMA}")
    event_id = event.get("id")
    if not isinstance(event_id, str) or not ID_RE.fullmatch(event_id):
        errors.append("id must have shape cg-YYYY-MM-DD-<slug> without whitespace")
    else:
        try:
            year, month, day = (int(part) for part in ID_RE.fullmatch(event_id).groups())
            datetime(year, month, day)
        except (ValueError, AttributeError):
            errors.append("id date must be a valid calendar date")
    parsed_ts = parse_z_timestamp(event.get("ts"))
    if parsed_ts is None:
        errors.append("ts must be a valid UTC ISO-8601 timestamp ending in Z")
    elif now is not None and (parsed_ts - now).total_seconds() > MAX_CLOCK_SKEW_SECONDS:
        errors.append("ts is future-dated beyond the 300 second clock-skew guard")
    if not _controlled_str(event.get("actor"), seat_policy.seats):
        errors.append(f"actor must be one of {sorted(seat_policy.seats)}")
    if not SHA256_RE.fullmatch(str(event.get("lane_parent_sha", ""))):
        errors.append("lane_parent_sha must be lowercase sha256 hex")
    if "status" in event:
        errors.append("status field is forbidden because state is derived")


def _validate_artifact_binding_field(
    event: dict[str, Any],
    errors: list[str],
    *,
    required: bool,
    check_file_realpath: bool,
) -> None:
    if "artifact_binding" not in event:
        if required:
            errors.append("artifact_binding is required")
        return
    errors.extend(
        f"artifact_binding: {error}"
        for error in artifact_binding_errors(
            event["artifact_binding"], check_file_realpath=check_file_realpath
        )
    )


def _validate_declare(event: dict[str, Any], errors: list[str], seat_policy: SeatPolicy) -> None:
    errors.extend(
        _require(
            event,
            {
                "subject",
                "owner",
                "counterparty",
                "involvement",
                "gate",
                "uncertainty",
                "artifact_refs",
                "red_lines",
            },
            "declare",
        )
    )
    if not _nonempty_str(event.get("subject")):
        errors.append("declare subject must be a non-empty string")
    if not _controlled_str(event.get("owner"), seat_policy.peer_seats):
        errors.append("declare owner must be one of the configured peer seats")
    if not _controlled_str(event.get("counterparty"), seat_policy.peer_seats):
        errors.append("declare counterparty must be one of the configured peer seats")
    if event.get("owner") == event.get("counterparty"):
        errors.append("declare owner and counterparty must be distinct")
    if event.get("owner") != event.get("actor"):
        errors.append("declare actor must be the owner")
    involvement = event.get("involvement")
    if not _controlled_str(involvement, INVOLVEMENTS):
        errors.append(f"declare involvement must be one of {sorted(INVOLVEMENTS)}")
    if not _controlled_str(event.get("gate"), GATES):
        errors.append(f"declare gate must be one of {sorted(GATES)}")
    if not _controlled_str(event.get("uncertainty"), UNCERTAINTIES):
        errors.append(f"declare uncertainty must be one of {sorted(UNCERTAINTIES)}")
    red_lines = event.get("red_lines")
    if not _string_list(red_lines):
        errors.append("declare red_lines must be a list of strings")
        red_lines = []
    unknown_red_lines = sorted(set(red_lines or []) - RED_LINES)
    if unknown_red_lines:
        errors.append(f"declare red_lines contain unknown values: {unknown_red_lines}")
    if red_lines and not _nonempty_str(event.get("materiality")):
        errors.append("declare materiality is required when red_lines is non-empty")
    if red_lines and involvement in {"alone", "notify", "consult"}:
        errors.append("declare with material red_lines cannot use involvement below counter-seat")
    if not _string_list(event.get("artifact_refs")):
        errors.append("declare artifact_refs must be a list of strings; empty list is valid")

    needs_timeout = involvement in {"consult", "counter-seat", "joint"}
    if needs_timeout:
        if parse_z_timestamp(event.get("respond_by")) is None:
            errors.append(
                "declare respond_by is required as a UTC Z timestamp for this involvement"
            )
        if not _controlled_str(event.get("timeout_mode"), TIMEOUT_MODES):
            errors.append("declare timeout_mode is required and must be a controlled value")
    needs_rollback = involvement in {"counter-seat", "joint"} or bool(red_lines)
    if needs_rollback and not _nonempty_str(event.get("rollback_note")):
        errors.append("declare rollback_note is required for counter-seat/joint/material red lines")
    if (
        involvement == "counter-seat"
        and bool(red_lines)
        and event.get("timeout_mode") == "yellow-proceed"
    ):
        errors.append("material red-line counter-seat cannot use yellow-proceed")
    _validate_artifact_binding_field(
        event,
        errors,
        required=involvement in {"counter-seat", "joint"},
        check_file_realpath=True,
    )
    if "urgent" in event and not isinstance(event["urgent"], bool):
        errors.append("declare urgent must be boolean when present")
    for field in ("repo", "branch", "plan_ref", "mesh_ref"):
        if field in event and not isinstance(event[field], str):
            errors.append(f"declare {field} must be a string when present")
    if "base_sha" in event and not re.fullmatch(r"[0-9a-f]{40}", str(event["base_sha"])):
        errors.append("declare base_sha must be lowercase 40-hex sha when present")


def _validate_review(event: dict[str, Any], errors: list[str], event_type: str) -> None:
    _validate_artifact_binding_field(event, errors, required=True, check_file_realpath=True)
    if not _string_list(event.get("independent_checks")) or not event.get("independent_checks"):
        errors.append(f"{event_type} independent_checks must be a non-empty list of strings")
    if not _string_list(event.get("residual_risks")):
        errors.append(f"{event_type} residual_risks must be a list of strings; empty list is valid")
    if "nonblocking_notes" in event and not _string_list(event["nonblocking_notes"]):
        errors.append(f"{event_type} nonblocking_notes must be a list of strings")
    if event_type == "block":
        if not _controlled_str(event.get("red_line"), RED_LINES):
            errors.append("block red_line must be a controlled red-line value")
        if not _nonempty_str(event.get("evidence")):
            errors.append("block evidence must be a non-empty string")
        if not _nonempty_str(event.get("minimal_falsifier")):
            errors.append("block minimal_falsifier must be a non-empty string")


def _validate_comment(event: dict[str, Any], errors: list[str]) -> None:
    if not _nonempty_str(event.get("note")):
        errors.append("comment note must be a non-empty string")
    if "artifact_binding" in event:
        _validate_artifact_binding_field(event, errors, required=False, check_file_realpath=True)
    for field in ("independent_checks", "residual_risks", "nonblocking_notes"):
        if field in event and not _string_list(event[field]):
            errors.append(f"comment {field} must be a list of strings")


def _validate_validate(event: dict[str, Any], errors: list[str]) -> None:
    _validate_artifact_binding_field(event, errors, required=True, check_file_realpath=True)
    if not _controlled_str(event.get("validation_role"), VALIDATION_ROLES):
        errors.append("validate validation_role must be owner or counterparty")
    if not _controlled_str(event.get("result"), VALIDATE_RESULTS):
        errors.append("validate result must be pass or fail")
    if not _string_list(event.get("independent_checks")) or not event.get("independent_checks"):
        errors.append("validate independent_checks must be a non-empty list of strings")
    for field in ("evidence_refs", "residual_risks"):
        if not _string_list(event.get(field)):
            errors.append(f"validate {field} must be a list of strings")


def _validate_change(event: dict[str, Any], errors: list[str], event_type: str) -> None:
    if not isinstance(event.get("changes"), dict) or not event.get("changes"):
        errors.append(f"{event_type} changes must be a non-empty object")
        changes: dict[str, Any] = {}
    else:
        changes = event["changes"]
    if event_type == "reclassify":
        if "involvement" in changes and not _controlled_str(changes["involvement"], INVOLVEMENTS):
            errors.append("reclassify changes.involvement must be a controlled value")
        if "gate" in changes and not _controlled_str(changes["gate"], GATES):
            errors.append("reclassify changes.gate must be a controlled value")
        if "uncertainty" in changes and not _controlled_str(changes["uncertainty"], UNCERTAINTIES):
            errors.append("reclassify changes.uncertainty must be a controlled value")
        if "timeout_mode" in changes and not _controlled_str(
            changes["timeout_mode"], TIMEOUT_MODES
        ):
            errors.append("reclassify changes.timeout_mode must be a controlled value")
        if "respond_by" in changes and parse_z_timestamp(changes["respond_by"]) is None:
            errors.append("reclassify changes.respond_by must be a UTC Z timestamp")
        if "red_lines" in changes:
            red_lines = changes["red_lines"]
            if (
                not isinstance(red_lines, list)
                or any(not isinstance(item, str) for item in red_lines)
                or any(not _controlled_str(item, RED_LINES) for item in red_lines)
            ):
                errors.append("reclassify changes.red_lines must use controlled red-line strings")
        if "materiality" in changes and not _nonempty_str(changes["materiality"]):
            errors.append("reclassify changes.materiality must be a non-empty string")
    if not _nonempty_str(event.get("reason")):
        errors.append(f"{event_type} reason must be a non-empty string")


def _validate_operator(event: dict[str, Any], errors: list[str], seat_policy: SeatPolicy) -> None:
    _validate_artifact_binding_field(event, errors, required=True, check_file_realpath=True)
    decision = event.get("decision")
    if not _controlled_str(decision, DECISIONS):
        errors.append(f"operator-decision decision must be one of {sorted(DECISIONS)}")
    scope = event.get("scope")
    if not isinstance(scope, dict):
        errors.append("operator-decision scope must be an object")
    else:
        transitions = scope.get("transitions")
        if (
            not _string_list(transitions)
            or not transitions
            or any(not _controlled_str(item, PROTECTED_TRANSITIONS) for item in transitions)
        ):
            errors.append("operator scope.transitions must name protected transitions")
        unknown_scope_fields = sorted(set(scope) - {"transitions", "note"})
        if unknown_scope_fields:
            errors.append(f"operator scope has unknown fields: {unknown_scope_fields}")
        if "note" in scope and not isinstance(scope["note"], str):
            errors.append("operator scope.note must be a string when present")
    if not _nonempty_str(event.get("rationale")):
        errors.append("operator-decision rationale must be a non-empty string")
    expires_at = event.get("expires_at", "missing")
    rationale = event.get("non_expiring_rationale", "missing")
    if expires_at == "missing" or rationale == "missing":
        errors.append("operator-decision requires expires_at and non_expiring_rationale fields")
    if expires_at is not None and parse_z_timestamp(expires_at) is None:
        errors.append("operator-decision expires_at must be null or a UTC Z timestamp")
    if expires_at is None and not _nonempty_str(rationale):
        errors.append("non-expiring operator decisions require non_expiring_rationale")
    if decision == "break-glass-override" and expires_at is None:
        errors.append("break-glass-override requires non-null expires_at")


def validate_event_structural(
    event: Any,
    *,
    lane_actor: str | None = None,
    now: datetime | None = None,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
) -> list[str]:
    """Return structural validation errors for one event object.

    This validates schema shape, controlled vocabulary, conditional required
    fields, timestamp form, actor/lane consistency, and artifact-binding shape.
    It does not derive gate state; contextual validity belongs to the fold.
    """
    if not isinstance(event, dict):
        return ["event must be a JSON object"]
    errors: list[str] = []
    event_type = event.get("type")
    if not _controlled_str(event_type, EVENT_TYPES):
        errors.append(f"type must be one of {sorted(EVENT_TYPES)}")
        return errors
    errors.extend(_check_unknown_fields(event, event_type))
    errors.extend(_require(event, COMMON_FIELDS, event_type))
    _validate_common(event, errors, now, seat_policy)
    if lane_actor is not None and event.get("actor") != lane_actor:
        errors.append(f"actor {event.get('actor')!r} does not match lane {lane_actor!r}")

    if event_type == "declare":
        _validate_declare(event, errors, seat_policy)
    elif event_type in {"pass", "block"}:
        errors.extend(
            _require(
                event, {"artifact_binding", "independent_checks", "residual_risks"}, event_type
            )
        )
        _validate_review(event, errors, event_type)
    elif event_type == "comment":
        errors.extend(_require(event, {"note"}, event_type))
        _validate_comment(event, errors)
    elif event_type == "validate":
        errors.extend(
            _require(
                event,
                {
                    "artifact_binding",
                    "validation_role",
                    "result",
                    "independent_checks",
                    "evidence_refs",
                    "residual_risks",
                },
                event_type,
            )
        )
        _validate_validate(event, errors)
    elif event_type in {"amend", "reclassify"}:
        _validate_change(event, errors, event_type)
    elif event_type == "rebut":
        errors.extend(_require(event, {"responds_to", "evidence", "reason"}, event_type))
        if not _nonempty_str(event.get("responds_to")):
            errors.append("rebut responds_to must be a non-empty string")
        if not _nonempty_str(event.get("evidence")):
            errors.append("rebut evidence must be a non-empty string")
        if not _nonempty_str(event.get("reason")):
            errors.append("rebut reason must be a non-empty string")
    elif event_type == "escalate":
        errors.extend(_require(event, {"question", "reason"}, event_type))
        if not _nonempty_str(event.get("question")):
            errors.append("escalate question must be a non-empty string")
        if not _nonempty_str(event.get("reason")):
            errors.append("escalate reason must be a non-empty string")
        if "urgent" in event and not isinstance(event["urgent"], bool):
            errors.append("escalate urgent must be boolean when present")
    elif event_type == "operator-decision":
        errors.extend(
            _require(
                event,
                {
                    "artifact_binding",
                    "decision",
                    "scope",
                    "rationale",
                    "expires_at",
                    "non_expiring_rationale",
                },
                event_type,
            )
        )
        if event.get("actor") != seat_policy.operator_seat:
            errors.append("operator-decision actor must be the configured operator seat")
        _validate_operator(event, errors, seat_policy)
    elif event_type == "close":
        errors.extend(_require(event, {"outcome", "note"}, event_type))
        if not _controlled_str(event.get("outcome"), CLOSE_OUTCOMES):
            errors.append(f"close outcome must be one of {sorted(CLOSE_OUTCOMES)}")
        if not _nonempty_str(event.get("note")):
            errors.append("close note must be a non-empty string")
    return errors


def validate_event(
    event: Any,
    *,
    lane_actor: str | None = None,
    now: datetime | None = None,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
) -> None:
    """Raise ValueError if structural validation fails."""
    errors = validate_event_structural(
        event, lane_actor=lane_actor, now=now, seat_policy=seat_policy
    )
    if errors:
        raise ValueError("; ".join(errors))
