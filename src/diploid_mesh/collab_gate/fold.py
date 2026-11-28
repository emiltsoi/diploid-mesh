"""Lane parsing, lint, and evaluation-mode derivation for collab-gate."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from diploid_mesh.collab_gate.canon import (
    artifact_binding_errors,
    binding_equal,
    canonical_json_line,
    sha256_hex,
)
from diploid_mesh.collab_gate.schema import (
    DEFAULT_SEAT_POLICY,
    GATES,
    INVOLVEMENTS,
    PROTECTED_TRANSITIONS,
    RED_LINES,
    TIMEOUT_MODES,
    SeatPolicy,
    parse_z_timestamp,
    utc_now,
    validate_event_structural,
)

OWNER_EVENT_TYPES = {"declare", "amend", "reclassify", "rebut", "validate", "close"}
COUNTERPARTY_EVENT_TYPES = {"pass", "block", "comment", "validate"}
PERMIT_DECISIONS = {"risk-accepted", "arbitrated-proceed", "break-glass-override"}
FORBID_DECISIONS = {"arbitrated-stop"}


@dataclass
class StoredEvent:
    lane: str
    lane_seq: int
    raw_line: bytes
    event: dict[str, Any] | None
    parse_error: str | None = None
    canonical_error: str | None = None
    chain_error: str | None = None
    structural_errors: list[str] = field(default_factory=list)
    context_errors: list[str] = field(default_factory=list)
    order_index: int = -1

    @property
    def event_id(self) -> str | None:
        if not isinstance(self.event, dict):
            return None
        value = self.event.get("id")
        return value if isinstance(value, str) else None

    @property
    def event_type(self) -> str | None:
        if not isinstance(self.event, dict):
            return None
        value = self.event.get("type")
        return value if isinstance(value, str) else None

    @property
    def actor(self) -> str:
        if not isinstance(self.event, dict):
            return ""
        value = self.event.get("actor")
        return value if isinstance(value, str) else ""

    @property
    def ts(self) -> str:
        if not isinstance(self.event, dict):
            return ""
        value = self.event.get("ts")
        return value if isinstance(value, str) else ""

    @property
    def base_errors(self) -> list[str]:
        errors: list[str] = []
        if self.parse_error:
            errors.append(self.parse_error)
        if self.canonical_error:
            errors.append(self.canonical_error)
        if self.chain_error:
            errors.append(self.chain_error)
        errors.extend(self.structural_errors)
        return errors

    @property
    def errors(self) -> list[str]:
        return self.base_errors + self.context_errors

    @property
    def structurally_usable(self) -> bool:
        return not self.base_errors and self.event is not None

    @property
    def valid(self) -> bool:
        return not self.errors and self.event is not None

    def summary(self) -> dict[str, Any]:
        return {
            "lane": self.lane,
            "lane_seq": self.lane_seq,
            "order_index": self.order_index,
            "id": self.event_id,
            "type": self.event_type,
            "actor": self.actor,
            "ts": self.ts,
            "valid": self.valid,
            "errors": self.errors,
        }


@dataclass
class LaneRead:
    events: list[StoredEvent]
    lane_health: str
    lane_details: dict[str, dict[str, Any]]


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-standard JSON numeric constant {value}")


def _read_lane_file(
    path: Path, seat: str, now: datetime, seat_policy: SeatPolicy
) -> tuple[list[StoredEvent], dict[str, Any]]:
    events: list[StoredEvent] = []
    corrupt = False
    degraded = False
    data = path.read_bytes() if path.exists() else b""
    lines = data.splitlines(keepends=True)
    prior = b""
    for seq, raw in enumerate(lines):
        expected_parent = sha256_hex(prior)
        parse_error: str | None = None
        canonical_error: str | None = None
        chain_error: str | None = None
        structural_errors: list[str] = []
        event: dict[str, Any] | None = None

        if not raw.endswith(b"\n"):
            parse_error = "torn line missing newline terminator"
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            text = ""
            parse_error = f"line is not valid UTF-8: {exc}"
        if text:
            payload_text = text.removesuffix("\n")
            try:
                parsed = json.loads(payload_text, parse_constant=_reject_json_constant)
            except ValueError as exc:
                parse_error = f"line is not valid JSON: {exc}"
            else:
                if not isinstance(parsed, dict):
                    parse_error = "line JSON must be an object"
                else:
                    event = parsed
        if parse_error:
            corrupt = True
        if event is not None:
            try:
                canonical_line = canonical_json_line(event)
            except (TypeError, ValueError, UnicodeEncodeError) as exc:
                canonical_line = None
                canonical_error = f"line cannot be canonically serialized: {exc}"
                degraded = True
            if canonical_line is not None and canonical_line != raw:
                canonical_error = "line is not canonical JSON serialization"
                degraded = True
            if event.get("lane_parent_sha") != expected_parent:
                chain_error = "lane_parent_sha does not match preceding lane bytes"
                degraded = True
            structural_errors = validate_event_structural(
                event, lane_actor=seat, now=now, seat_policy=seat_policy
            )
            if structural_errors:
                degraded = True
        events.append(
            StoredEvent(
                lane=seat,
                lane_seq=seq,
                raw_line=raw,
                event=event,
                parse_error=parse_error,
                canonical_error=canonical_error,
                chain_error=chain_error,
                structural_errors=structural_errors,
            )
        )
        prior += raw
    if data and not lines:
        corrupt = True
    details = {
        "path": str(path),
        "bytes": len(data),
        "lines": len(lines),
        "corrupt": corrupt,
        "degraded": degraded or corrupt,
        "sha256": sha256_hex(data),
    }
    return events, details


def read_lanes(
    root: str | Path,
    *,
    now: datetime | None = None,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
) -> LaneRead:
    """Read all lane files and mark parse/canonical/chain/structural validity."""
    effective_now = now or utc_now()
    lanes_root = Path(root).expanduser() / "lanes"
    events: list[StoredEvent] = []
    details: dict[str, dict[str, Any]] = {}
    any_corrupt = False
    any_degraded = False
    if lanes_root.exists():
        lane_files = sorted(lanes_root.glob("*.jsonl"))
    else:
        lane_files = []
    for path in lane_files:
        seat = path.name[: -len(".jsonl")]
        lane_events, lane_detail = _read_lane_file(path, seat, effective_now, seat_policy)
        events.extend(lane_events)
        details[seat] = lane_detail
        any_corrupt = any_corrupt or lane_detail["corrupt"]
        any_degraded = any_degraded or lane_detail["degraded"]

    events.sort(key=lambda item: (item.ts, item.actor, item.lane, item.lane_seq))
    for index, event in enumerate(events):
        event.order_index = index
    health = "corrupt" if any_corrupt else "degraded" if any_degraded else "ok"
    return LaneRead(events=events, lane_health=health, lane_details=details)


@dataclass
class GateContext:
    gate_id: str
    events: list[StoredEvent]
    declaration_seen: bool = False
    declaration_structurally_valid: bool = False
    declaration_event: StoredEvent | None = None
    declaration_conflicted: bool = False
    owner: str | None = None
    counterparty: str | None = None

    def declaration_validity(self) -> str:
        if self.declaration_conflicted:
            return "conflicted"
        if not self.declaration_seen:
            return "missing"
        if not self.declaration_structurally_valid:
            return "malformed-not-a-gate"
        return "valid"

    def valid_events(self) -> list[StoredEvent]:
        return [event for event in self.events if event.valid]


RECLASSIFY_KEYS = {
    "involvement",
    "gate",
    "red_lines",
    "materiality",
    "timeout_mode",
    "respond_by",
    "uncertainty",
    "rollback_note",
}


def _nonempty_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def classification_consistency_errors(values: dict[str, Any]) -> list[str]:
    """Return cross-field classification errors created by a reclassification."""
    errors: list[str] = []
    involvement = values.get("involvement")
    red_lines = values.get("red_lines") if isinstance(values.get("red_lines"), list) else []
    if red_lines and not _nonempty_text(values.get("materiality")):
        errors.append("materiality is required when red_lines is non-empty")
    if red_lines and involvement in {"alone", "notify", "consult"}:
        errors.append("material red_lines cannot use involvement below counter-seat")
    if involvement in {"consult", "counter-seat", "joint"}:
        if parse_z_timestamp(values.get("respond_by")) is None:
            errors.append("respond_by is required as a UTC Z timestamp for this involvement")
        if values.get("timeout_mode") not in TIMEOUT_MODES:
            errors.append("timeout_mode is required and must be controlled")
    if (involvement in {"counter-seat", "joint"} or red_lines) and not _nonempty_text(
        values.get("rollback_note")
    ):
        errors.append("rollback_note is required for counter-seat/joint/material red lines")
    if (
        involvement == "counter-seat"
        and red_lines
        and values.get("timeout_mode") == "yellow-proceed"
    ):
        errors.append("material red-line counter-seat cannot use yellow-proceed")
    return errors


def contextualize_gate(events: list[StoredEvent], seat_policy: SeatPolicy) -> GateContext:
    """Apply authority, uniqueness, and temporal classification rules to one gate."""
    gate_id = next((event.event_id for event in events if event.event_id), "unknown")
    context = GateContext(gate_id=gate_id, events=events)
    current_classification: dict[str, Any] = {}

    for event in events:
        # Even a malformed first declare establishes the id as a malformed gate.
        # Otherwise a second declare could look like a repair path; the protocol
        # deliberately requires a fresh gate id instead.
        if not context.declaration_seen and event.event_type == "declare":
            context.declaration_seen = True
            context.declaration_event = event
            context.declaration_structurally_valid = event.structurally_usable
            if event.structurally_usable and isinstance(event.event, dict):
                context.owner = event.event.get("owner")
                context.counterparty = event.event.get("counterparty")
                current_classification = dict(event.event)
            continue

        if not event.structurally_usable:
            continue
        assert event.event is not None
        payload = event.event
        event_type = event.event_type
        actor = event.actor

        if not context.declaration_seen:
            event.context_errors.append("orphan event before any declaration")
            continue

        if event_type == "declare":
            context.declaration_conflicted = True
            event.context_errors.append("duplicate declare for gate id")
            continue

        if not context.declaration_structurally_valid:
            event.context_errors.append("event cannot be valid without a valid declaration")
            continue

        owner = context.owner
        counterparty = context.counterparty

        if event_type in OWNER_EVENT_TYPES and event_type not in COUNTERPARTY_EVENT_TYPES:
            if actor != owner:
                event.context_errors.append("authority violation: event type is owner-only")
                continue
        elif event_type in COUNTERPARTY_EVENT_TYPES and event_type not in OWNER_EVENT_TYPES:
            if actor != counterparty:
                event.context_errors.append("authority violation: event type is counterparty-only")
                continue
        elif event_type == "validate":
            expected_role = (
                "owner" if actor == owner else "counterparty" if actor == counterparty else None
            )
            if expected_role is None:
                event.context_errors.append(
                    "authority violation: validate actor is not a gate seat"
                )
                continue
            if payload.get("validation_role") != expected_role:
                event.context_errors.append("validate validation_role does not match actor role")
                continue
            if current_classification.get("involvement") != "joint":
                event.context_errors.append("validate is valid only while involvement is joint")
                continue
        elif event_type == "escalate":
            if actor not in {owner, counterparty}:
                event.context_errors.append(
                    "authority violation: only owner or counterparty may escalate"
                )
                continue
        elif event_type == "operator-decision" and actor != seat_policy.operator_seat:
            event.context_errors.append(
                "authority violation: only the operator seat may write operator-decision"
            )
            continue

        if event_type in {"pass", "block", "comment"} and actor != counterparty:
            event.context_errors.append(
                "authority violation: review events require the counterparty"
            )
            continue
        if event_type in {"amend", "reclassify", "rebut", "close"} and actor != owner:
            event.context_errors.append("authority violation: owner keeps these event types")
            continue

        if event_type == "reclassify":
            changes = payload.get("changes") or {}
            if not isinstance(changes, dict):
                event.context_errors.append("reclassify changes must be an object")
                continue
            unknown_change_keys = sorted(set(changes) - RECLASSIFY_KEYS)
            if unknown_change_keys:
                event.context_errors.append(
                    f"reclassify changes contain non-classification keys: {unknown_change_keys}"
                )
                continue
            prospective = dict(current_classification)
            prospective.update(changes)
            consistency_errors = classification_consistency_errors(prospective)
            if consistency_errors:
                event.context_errors.extend(consistency_errors)
                continue
            current_classification = prospective

    return context


def group_events(events: list[StoredEvent]) -> dict[str, list[StoredEvent]]:
    grouped: dict[str, list[StoredEvent]] = {}
    for event in events:
        if event.event_id:
            grouped.setdefault(event.event_id, []).append(event)
    return grouped


def _event_json(event: StoredEvent) -> dict[str, Any]:
    return event.event if isinstance(event.event, dict) else {}


def _latest_valid(events: list[StoredEvent], event_types: set[str]) -> StoredEvent | None:
    candidates = [event for event in events if event.valid and event.event_type in event_types]
    if not candidates:
        return None
    return max(candidates, key=lambda event: event.order_index)


def _latest_reclassify_order(events: list[StoredEvent]) -> int:
    candidates = [event for event in events if event.valid and event.event_type == "reclassify"]
    if not candidates:
        return -1
    return max(event.order_index for event in candidates)


def _latest_amend_or_reclassify_order(events: list[StoredEvent]) -> int:
    candidates = [
        event for event in events if event.valid and event.event_type in {"amend", "reclassify"}
    ]
    if not candidates:
        return -1
    return max(event.order_index for event in candidates)


def _classification(context: GateContext) -> dict[str, Any]:
    declaration = context.declaration_event
    if declaration is None or not declaration.valid:
        return {}
    values = dict(_event_json(declaration))
    for event in context.valid_events():
        if event.event_type != "reclassify" or declaration.order_index >= event.order_index:
            continue
        changes = _event_json(event).get("changes") or {}
        if not isinstance(changes, dict):
            continue
        for key, value in changes.items():
            values[key] = value
    return values


def _valid_reclassification_values(events: list[StoredEvent]) -> list[str]:
    """Return contextual reclassification errors not visible structurally."""
    errors: list[str] = []
    for event in events:
        if event.event_type != "reclassify" or not event.structurally_usable:
            continue
        changes = _event_json(event).get("changes") or {}
        if not isinstance(changes, dict):
            continue
        if "involvement" in changes and changes["involvement"] not in INVOLVEMENTS:
            errors.append("reclassify changes.involvement is not a controlled value")
        if "gate" in changes and changes["gate"] not in GATES:
            errors.append("reclassify changes.gate is not a controlled value")
        if "timeout_mode" in changes and changes["timeout_mode"] not in TIMEOUT_MODES:
            errors.append("reclassify changes.timeout_mode is not a controlled value")
        if "red_lines" in changes:
            red_lines = changes["red_lines"]
            if not isinstance(red_lines, list) or any(item not in RED_LINES for item in red_lines):
                errors.append("reclassify changes.red_lines is not a controlled string list")
        if "respond_by" in changes and parse_z_timestamp(changes["respond_by"]) is None:
            errors.append("reclassify changes.respond_by is not a UTC Z timestamp")
    return errors


def _timeout_state(classification: dict[str, Any], now: datetime) -> str:
    involvement = classification.get("involvement")
    if involvement not in {"consult", "counter-seat", "joint"}:
        return "not-applicable"
    respond_by = parse_z_timestamp(classification.get("respond_by"))
    timeout_mode = classification.get("timeout_mode")
    if respond_by is None or timeout_mode not in TIMEOUT_MODES:
        return "not-applicable"
    if now <= respond_by:
        return "within-window"
    return f"expired-{timeout_mode}"


def _verdict_state(
    events: list[StoredEvent],
    artifact_binding: dict[str, Any],
) -> str:
    verdicts = [event for event in events if event.valid and event.event_type in {"pass", "block"}]
    if not verdicts:
        return "none"
    latest_classification_change = _latest_amend_or_reclassify_order(events)
    latest_fresh: StoredEvent | None = None
    for event in verdicts:
        binding = _event_json(event).get("artifact_binding")
        exact = isinstance(binding, dict) and binding_equal(binding, artifact_binding)
        classification_fresh = latest_classification_change < event.order_index
        if (
            exact
            and classification_fresh
            and (latest_fresh is None or event.order_index > latest_fresh.order_index)
        ):
            latest_fresh = event
    if latest_fresh is None:
        return "stale-verdict"
    return "passed" if latest_fresh.event_type == "pass" else "blocked"


def _validation_state(
    events: list[StoredEvent],
    artifact_binding: dict[str, Any],
    involvement: str | None,
) -> str:
    if involvement != "joint":
        return "not-required"
    roles = ("owner", "counterparty")
    latest_exact: dict[str, StoredEvent] = {}
    has_nonmatching: dict[str, bool] = {role: False for role in roles}
    for event in events:
        if not event.valid or event.event_type != "validate":
            continue
        payload = _event_json(event)
        role = payload.get("validation_role")
        if role not in roles:
            continue
        binding = payload.get("artifact_binding")
        if isinstance(binding, dict) and binding_equal(binding, artifact_binding):
            if role not in latest_exact or event.order_index > latest_exact[role].order_index:
                latest_exact[role] = event
        else:
            has_nonmatching[role] = True

    def role_state(role: str) -> str:
        latest = latest_exact.get(role)
        if latest is not None:
            return "pass" if _event_json(latest).get("result") == "pass" else "fail"
        if has_nonmatching[role]:
            return "stale"
        return "missing"

    states = {role: role_state(role) for role in roles}
    if "fail" in states.values():
        return "failed"
    if all(state == "pass" for state in states.values()):
        return "complete"
    if any(state == "stale" for state in states.values()):
        return "stale"
    if states["owner"] == "pass" and states["counterparty"] == "missing":
        return "owner-passed"
    if states["counterparty"] == "pass" and states["owner"] == "missing":
        return "counterparty-passed"
    return "incomplete"


def _escalation_state(events: list[StoredEvent]) -> str:
    state = "none"
    for event in sorted(events, key=lambda item: item.order_index):
        if not event.valid:
            continue
        if event.event_type == "escalate":
            state = "open"
        elif event.event_type == "operator-decision" and state == "open":
            state = "operator-resolved"
        elif event.event_type == "close" and state in {"open", "operator-resolved"}:
            state = "moot-closed"
    return state


def _operator_state(
    events: list[StoredEvent],
    artifact_binding: dict[str, Any],
    transition: str,
    now: datetime,
) -> str:
    latest = _latest_valid(events, {"operator-decision"})
    if latest is None:
        return "none"
    payload = _event_json(latest)
    expires_at = parse_z_timestamp(payload.get("expires_at")) if payload.get("expires_at") else None
    if expires_at is not None and now >= expires_at:
        return "expired"
    binding = payload.get("artifact_binding")
    scope = payload.get("scope") if isinstance(payload.get("scope"), dict) else {}
    transitions = scope.get("transitions") if isinstance(scope.get("transitions"), list) else []
    if not isinstance(binding, dict) or not binding_equal(binding, artifact_binding):
        return "out-of-scope"
    if transition not in transitions:
        return "out-of-scope"
    decision = payload.get("decision")
    if decision in FORBID_DECISIONS:
        return "active-forbid"
    if decision in PERMIT_DECISIONS:
        return "active-permit"
    return "out-of-scope"


def _closure_state(events: list[StoredEvent]) -> str:
    latest = _latest_valid(events, {"close"})
    if latest is None:
        return "open"
    outcome = _event_json(latest).get("outcome")
    return {
        "completed": "closed-completed",
        "abandoned": "closed-abandoned",
        "superseded": "closed-superseded",
    }.get(outcome, "open")


def _consult_response_satisfies(events: list[StoredEvent], counterparty: str | None) -> bool:
    if counterparty is None:
        return False
    reclassify_order = _latest_reclassify_order(events)
    for event in events:
        if not event.valid or event.actor != counterparty:
            continue
        if event.event_type not in {"comment", "pass"}:
            continue
        if event.order_index > reclassify_order:
            return True
    return False


def _satisfaction(
    *,
    lane_health: str,
    declaration_validity: str,
    involvement: str | None,
    verdict_state: str,
    validation_state: str,
    timeout_state: str,
    operator_state: str,
    closure_state: str,
    consult_response: bool,
    red_lines: list[str],
) -> str:
    if lane_health == "corrupt":
        return "unknown"
    if closure_state.startswith("closed-"):
        return "not-required"
    if declaration_validity != "valid":
        return "unsatisfied"
    if operator_state == "active-forbid":
        return "unsatisfied"
    if involvement in {"alone", "notify"}:
        return "not-required"
    if involvement == "consult":
        if consult_response or timeout_state == "expired-yellow-proceed":
            return "satisfied"
        if operator_state == "active-permit":
            return "satisfied"
        return "unsatisfied"
    if involvement == "counter-seat":
        if verdict_state == "passed" or operator_state == "active-permit":
            return "satisfied"
        if not red_lines and timeout_state == "expired-yellow-proceed":
            return "satisfied"
        return "unsatisfied"
    if involvement == "joint":
        validation_satisfied = validation_state == "complete" and (
            not red_lines or verdict_state == "passed"
        )
        if validation_satisfied or operator_state == "active-permit":
            return "satisfied"
        return "unsatisfied"
    return "unsatisfied"


def _contexts_by_gate(read: LaneRead, seat_policy: SeatPolicy) -> dict[str, GateContext]:
    grouped = group_events(read.events)
    return {gate_id: contextualize_gate(events, seat_policy) for gate_id, events in grouped.items()}


def _health_with_context(read: LaneRead, contexts: dict[str, GateContext]) -> str:
    if read.lane_health == "corrupt":
        return "corrupt"
    contextual_malformed = any(
        event.context_errors for context in contexts.values() for event in context.events
    )
    reclassification_errors = any(
        _valid_reclassification_values(context.events) for context in contexts.values()
    )
    if read.lane_health == "degraded" or contextual_malformed or reclassification_errors:
        return "degraded"
    return "ok"


def lint_lanes(
    root: str | Path,
    *,
    gate_id: str | None = None,
    now: datetime | None = None,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
) -> dict[str, Any]:
    """Run lint mode. This mode never emits a satisfaction claim."""
    effective_now = now or utc_now()
    read = read_lanes(root, now=effective_now, seat_policy=seat_policy)
    contexts = _contexts_by_gate(read, seat_policy)
    lane_health = _health_with_context(read, contexts)
    selected = (
        {gate_id: contexts[gate_id]} if gate_id in contexts else ({} if gate_id else contexts)
    )
    gates: dict[str, Any] = {}
    for current_id, context in sorted(selected.items()):
        malformed = [event.summary() for event in context.events if event.errors]
        reclassify_errors = _valid_reclassification_values(context.events)
        gates[current_id] = {
            "declaration_validity": context.declaration_validity(),
            "event_count": len(context.events),
            "malformed_count": len(malformed) + len(reclassify_errors),
            "malformed_events": malformed,
            "contextual_reclassification_errors": reclassify_errors,
        }
    return {
        "schema": "collab-gate-lint/1",
        "mode": "lint",
        "generated_at": effective_now.isoformat().replace("+00:00", "Z"),
        "root": str(Path(root).expanduser()),
        "lane_health": lane_health,
        "lanes": read.lane_details,
        "gates": gates,
        "note": "lint mode validates evidence shape and emits no satisfaction claim",
    }


def evaluate_gate(
    root: str | Path,
    gate_id: str,
    artifact_binding: dict[str, Any],
    transition: str,
    *,
    now: datetime,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
) -> dict[str, Any]:
    """Run evaluation mode for one exact artifact binding and protected transition."""
    binding_errors = artifact_binding_errors(artifact_binding, check_file_realpath=True)
    if binding_errors:
        raise ValueError(f"evaluation artifact_binding is malformed: {binding_errors}")
    if transition not in PROTECTED_TRANSITIONS:
        raise ValueError(f"evaluation transition must be a protected transition: {transition!r}")
    if not isinstance(now, datetime):
        raise TypeError("evaluation now must be a datetime")
    effective_now = now
    read = read_lanes(root, now=effective_now, seat_policy=seat_policy)
    contexts = _contexts_by_gate(read, seat_policy)
    lane_health = _health_with_context(read, contexts)
    context = contexts.get(gate_id)
    if context is None:
        return {
            "schema": "collab-gate-evaluation/1",
            "mode": "evaluation",
            "generated_at": effective_now.isoformat().replace("+00:00", "Z"),
            "gate_id": gate_id,
            "artifact_binding": artifact_binding,
            "transition": transition,
            "lane_health": lane_health,
            "declaration_validity": "missing",
            "verdict_state": "none",
            "validation_state": "not-required",
            "timeout_state": "not-applicable",
            "escalation_state": "none",
            "operator_state": "none",
            "closure_state": "open",
            "satisfaction": "unknown" if lane_health == "corrupt" else "unsatisfied",
            "events": [],
        }

    classification = _classification(context)
    events = sorted(context.events, key=lambda item: item.order_index)
    valid_events = [event for event in events if event.valid]
    involvement = classification.get("involvement")
    verdict = _verdict_state(valid_events, artifact_binding)
    validation = _validation_state(valid_events, artifact_binding, involvement)
    timeout = _timeout_state(classification, effective_now)
    escalation = _escalation_state(valid_events)
    operator = _operator_state(valid_events, artifact_binding, transition, effective_now)
    closure = _closure_state(valid_events)
    declaration_validity = context.declaration_validity()
    red_lines = classification.get("red_lines")
    if not isinstance(red_lines, list):
        red_lines = []
    consult_response = _consult_response_satisfies(valid_events, context.counterparty)
    satisfaction = _satisfaction(
        lane_health=lane_health,
        declaration_validity=declaration_validity,
        involvement=involvement,
        verdict_state=verdict,
        validation_state=validation,
        timeout_state=timeout,
        operator_state=operator,
        closure_state=closure,
        consult_response=consult_response,
        red_lines=red_lines,
    )
    reclassify_errors = _valid_reclassification_values(events)
    return {
        "schema": "collab-gate-evaluation/1",
        "mode": "evaluation",
        "generated_at": effective_now.isoformat().replace("+00:00", "Z"),
        "gate_id": gate_id,
        "artifact_binding": artifact_binding,
        "transition": transition,
        "lane_health": lane_health,
        "declaration_validity": declaration_validity,
        "verdict_state": verdict,
        "validation_state": validation,
        "timeout_state": timeout,
        "escalation_state": escalation,
        "operator_state": operator,
        "closure_state": closure,
        "satisfaction": satisfaction,
        "consult_response_fresh": consult_response,
        "classification": {
            key: classification.get(key)
            for key in (
                "owner",
                "counterparty",
                "involvement",
                "gate",
                "red_lines",
                "respond_by",
                "timeout_mode",
            )
            if key in classification
        },
        "contextual_reclassification_errors": reclassify_errors,
        "events": [event.summary() for event in events],
    }
