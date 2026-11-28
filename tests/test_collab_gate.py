"""Acceptance-vector tests for collab-gate v0 fold semantics."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from diploid_mesh.collab_gate.canon import canonical_json_line, sha256_hex, sha256_manifest_v1
from diploid_mesh.collab_gate.fold import evaluate_gate, lint_lanes

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
GATE_ID = "cg-2026-11-28-test"
BASE_SHA = "a" * 40
HEAD_SHA = "b" * 40
OTHER_SHA = "c" * 40


def ts(minutes: int = 0) -> str:
    return (NOW + timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z")


def git_binding(head: str = HEAD_SHA, base: str = BASE_SHA) -> dict[str, Any]:
    return {"kind": "git-range", "repo": "diploid-mesh", "base_sha": base, "head_sha": head}


def base_fields(actor: str, minutes: int = 0, gate_id: str = GATE_ID) -> dict[str, Any]:
    return {"schema": "collab-gate/1", "id": gate_id, "ts": ts(minutes), "actor": actor}


def declare(**overrides: Any) -> dict[str, Any]:
    event = {
        **base_fields("seat-a", 0),
        "type": "declare",
        "subject": "test gate",
        "owner": "seat-a",
        "counterparty": "seat-b",
        "involvement": "counter-seat",
        "gate": "before-push",
        "red_lines": ["privacy"],
        "materiality": "privacy is materially affected",
        "uncertainty": "low",
        "artifact_refs": [],
        "artifact_binding": git_binding(),
        "respond_by": ts(60),
        "timeout_mode": "red-pause",
        "rollback_note": "do not push",
    }
    event.update(overrides)
    return event


def consult_declare(**overrides: Any) -> dict[str, Any]:
    event = declare(
        involvement="consult",
        red_lines=[],
        timeout_mode="yellow-proceed",
    )
    event.pop("artifact_binding", None)
    event.pop("rollback_note", None)
    event.pop("materiality", None)
    event.update(overrides)
    return event


def joint_declare(binding: dict[str, Any] | None = None, **overrides: Any) -> dict[str, Any]:
    event = declare(
        involvement="joint",
        red_lines=[],
        artifact_binding=binding or git_binding(),
        timeout_mode="red-pause",
    )
    event.pop("materiality", None)
    event.update(overrides)
    return event


def joint_redline_declare(
    binding: dict[str, Any] | None = None, **overrides: Any
) -> dict[str, Any]:
    event = joint_declare(binding)
    event["red_lines"] = ["privacy"]
    event["materiality"] = "privacy is materially affected"
    event.update(overrides)
    return event


def review_pass(binding: dict[str, Any] | None = None, **overrides: Any) -> dict[str, Any]:
    event = {
        **base_fields("seat-b", 10),
        "type": "pass",
        "artifact_binding": binding or git_binding(),
        "independent_checks": ["diff read"],
        "residual_risks": [],
        "nonblocking_notes": [],
    }
    event.update(overrides)
    return event


def review_block(binding: dict[str, Any] | None = None, **overrides: Any) -> dict[str, Any]:
    event = {
        **review_pass(binding),
        "type": "block",
        "red_line": "privacy",
        "evidence": "private path crosses boundary",
        "minimal_falsifier": "remove the private path or prove it is not consumed",
    }
    event.update(overrides)
    return event


def comment(**overrides: Any) -> dict[str, Any]:
    event = {**base_fields("seat-b", 10), "type": "comment", "note": "answered"}
    event.update(overrides)
    return event


def validate(
    role: str, actor: str, binding: dict[str, Any] | None = None, **overrides: Any
) -> dict[str, Any]:
    event = {
        **base_fields(actor, 10 if actor == "seat-a" else 11),
        "type": "validate",
        "artifact_binding": binding or git_binding(),
        "validation_role": role,
        "result": "pass",
        "independent_checks": ["preflight"],
        "evidence_refs": [],
        "residual_risks": [],
    }
    event.update(overrides)
    return event


def amend(minutes: int = 5, **overrides: Any) -> dict[str, Any]:
    event = {
        **base_fields("seat-a", minutes),
        "type": "amend",
        "changes": {"artifact_refs": ["repo:test"]},
        "reason": "logistics correction",
    }
    event.update(overrides)
    return event


def reclassify(minutes: int = 5, **overrides: Any) -> dict[str, Any]:
    event = {
        **base_fields("seat-a", minutes),
        "type": "reclassify",
        "changes": {"uncertainty": "medium"},
        "reason": "semantic correction",
    }
    event.update(overrides)
    return event


def escalate(minutes: int = 20, actor: str = "seat-a", **overrides: Any) -> dict[str, Any]:
    event = {
        **base_fields(actor, minutes),
        "type": "escalate",
        "question": "who decides?",
        "reason": "deadlock",
    }
    event.update(overrides)
    return event


def operator_decision(binding: dict[str, Any] | None = None, **overrides: Any) -> dict[str, Any]:
    event = {
        **base_fields("operator", 30),
        "type": "operator-decision",
        "artifact_binding": binding or git_binding(),
        "decision": "arbitrated-proceed",
        "scope": {"transitions": ["before-push"], "note": "this exact push"},
        "rationale": "operator accepted the risk",
        "expires_at": ts(120),
        "non_expiring_rationale": None,
    }
    event.update(overrides)
    return event


def close(**overrides: Any) -> dict[str, Any]:
    event = {
        **base_fields("seat-a", 40),
        "type": "close",
        "outcome": "completed",
        "note": "done",
    }
    event.update(overrides)
    return event


def write_lanes(root: Path, lanes: dict[str, list[dict[str, Any]]]) -> None:
    lane_dir = root / "lanes"
    lane_dir.mkdir(parents=True, exist_ok=True)
    for seat, events in lanes.items():
        data = b""
        for original in events:
            event = dict(original)
            event["lane_parent_sha"] = sha256_hex(data)
            data += canonical_json_line(event)
        (lane_dir / f"{seat}.jsonl").write_bytes(data)


def evaluate(
    tmp_path: Path, binding: dict[str, Any] | None = None, transition: str = "before-push"
):
    return evaluate_gate(
        tmp_path,
        GATE_ID,
        binding or git_binding(),
        transition,
        now=NOW + timedelta(minutes=30),
    )


def states(result: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "lane_health",
        "declaration_validity",
        "verdict_state",
        "validation_state",
        "timeout_state",
        "escalation_state",
        "operator_state",
        "closure_state",
        "satisfaction",
    )
    return {key: result[key] for key in keys}


def test_01_valid_declare_fresh_pass_satisfies(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_pass()]})
    assert states(evaluate(tmp_path))["verdict_state"] == "passed"
    assert states(evaluate(tmp_path))["satisfaction"] == "satisfied"


def test_02_valid_declare_fresh_block_unsatisfied(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_block()]})
    result = states(evaluate(tmp_path))
    assert result["verdict_state"] == "blocked"
    assert result["satisfaction"] == "unsatisfied"


def test_03_block_missing_falsifier_malformed(tmp_path: Path) -> None:
    bad = review_block()
    del bad["minimal_falsifier"]
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [bad]})
    lint = lint_lanes(tmp_path, now=NOW)
    assert lint["lane_health"] == "degraded"
    assert lint["gates"][GATE_ID]["malformed_count"] == 1


def test_04_missing_respond_by_malformed_not_a_gate(tmp_path: Path) -> None:
    bad = declare()
    del bad["respond_by"]
    write_lanes(tmp_path, {"seat-a": [bad]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_05_missing_timeout_mode_malformed_not_a_gate(tmp_path: Path) -> None:
    bad = declare()
    del bad["timeout_mode"]
    write_lanes(tmp_path, {"seat-a": [bad]})
    result = evaluate(tmp_path)
    assert result["declaration_validity"] == "malformed-not-a-gate"
    assert result["satisfaction"] == "unsatisfied"


@pytest.mark.parametrize("involvement", ["consult", "counter-seat", "joint"])
def test_04b_involved_declaration_missing_respond_by_malformed(
    tmp_path: Path, involvement: str
) -> None:
    bad = declare(involvement=involvement)
    del bad["respond_by"]
    write_lanes(tmp_path, {"seat-a": [bad]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


@pytest.mark.parametrize("involvement", ["consult", "counter-seat", "joint"])
def test_05b_involved_declaration_missing_timeout_mode_malformed(
    tmp_path: Path, involvement: str
) -> None:
    bad = declare(involvement=involvement)
    del bad["timeout_mode"]
    write_lanes(tmp_path, {"seat-a": [bad]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_06_wrong_actor_in_lane_malformed(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-b": [declare()]})
    assert lint_lanes(tmp_path, now=NOW)["lane_health"] == "degraded"


def test_07_yellow_timeout_is_degraded_never_assent(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [consult_declare()]})
    result = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=61),
    )
    assert result["timeout_state"] == "expired-yellow-proceed"
    assert result["verdict_state"] == "none"


def test_08_red_timeout_pauses_protected_transition(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()]})
    result = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=61),
    )
    assert result["timeout_state"] == "expired-red-pause"
    assert result["satisfaction"] == "unsatisfied"


def test_09_escalate_emil_timeout_does_not_fabricate_escalation(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(timeout_mode="escalate-emil")]})
    result = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=61),
    )
    assert result["timeout_state"] == "expired-escalate-emil"
    assert result["escalation_state"] == "none"


def test_10_actual_escalate_event_opens_escalation(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(), escalate()]})
    assert evaluate(tmp_path)["escalation_state"] == "open"


def test_11_timeout_and_escalation_are_orthogonal(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(timeout_mode="escalate-emil"), escalate()]})
    result = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=61),
    )
    assert result["timeout_state"] == "expired-escalate-emil"
    assert result["escalation_state"] == "open"


def test_12_corrupt_lane_and_closed_gate_are_orthogonal(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(), close(ts=ts(20))]})
    lane = tmp_path / "lanes" / "seat-a.jsonl"
    lane.write_bytes(lane.read_bytes() + b"{not-json")
    result = evaluate(tmp_path)
    assert result["lane_health"] == "corrupt"
    assert result["closure_state"] == "closed-completed"
    assert result["satisfaction"] == "unknown"


def test_13_head_movement_stales_verdict(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_pass()]})
    moved = git_binding(head=OTHER_SHA)
    assert evaluate(tmp_path, moved)["verdict_state"] == "stale-verdict"


def test_14_base_movement_stales_verdict(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_pass()]})
    moved = git_binding(base=OTHER_SHA)
    assert evaluate(tmp_path, moved)["verdict_state"] == "stale-verdict"


def file_binding(path: Path) -> dict[str, Any]:
    canonical = os.path.realpath(path)
    return {
        "kind": "file-digest",
        "path": canonical,
        "sha256": sha256_hex(path.read_bytes()),
    }


def test_15_file_digest_pass_freshness_and_digest_movement(tmp_path: Path) -> None:
    artifact = tmp_path / "runbook.md"
    artifact.write_text("runbook v1", encoding="utf-8")
    binding = file_binding(artifact)
    write_lanes(
        tmp_path, {"seat-a": [declare(artifact_binding=binding)], "seat-b": [review_pass(binding)]}
    )
    assert evaluate(tmp_path, binding)["verdict_state"] == "passed"
    artifact.write_text("runbook v2", encoding="utf-8")
    moved = file_binding(artifact)
    assert evaluate(tmp_path, moved)["verdict_state"] == "stale-verdict"


def artifact_bundle_binding(root: Path) -> dict[str, Any]:
    return {
        "kind": "artifact-digest",
        "artifact_ref": "migration-bundle",
        "digest_profile": "sha256-manifest-v1",
        "sha256": sha256_manifest_v1(root),
    }


def test_16_artifact_digest_joint_validation_and_movement(tmp_path: Path) -> None:
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    (bundle / "state.json").write_text('{"phase":1}\n', encoding="utf-8")
    binding = artifact_bundle_binding(bundle)
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_declare(binding), validate("owner", "seat-a", binding)],
            "seat-b": [validate("counterparty", "seat-b", binding)],
        },
    )
    result = evaluate(tmp_path, binding, "before-migration")
    assert result["validation_state"] == "complete"
    assert result["satisfaction"] == "satisfied"
    (bundle / "state.json").write_text('{"phase":2}\n', encoding="utf-8")
    moved = artifact_bundle_binding(bundle)
    moved_result = evaluate(tmp_path, moved, "before-migration")
    assert moved_result["validation_state"] == "stale"
    assert moved_result["satisfaction"] == "unsatisfied"


def test_17_pass_missing_artifact_binding_malformed(tmp_path: Path) -> None:
    bad = review_pass()
    del bad["artifact_binding"]
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [bad]})
    assert lint_lanes(tmp_path, now=NOW)["gates"][GATE_ID]["malformed_count"] == 1


def test_18_block_malformed_artifact_binding_malformed(tmp_path: Path) -> None:
    bad = review_block({"kind": "git-range", "repo": "x"})
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [bad]})
    assert lint_lanes(tmp_path, now=NOW)["gates"][GATE_ID]["malformed_count"] == 1


def test_19_amend_before_verdict_does_not_stale(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(), amend()], "seat-b": [review_pass()]})
    assert evaluate(tmp_path)["verdict_state"] == "passed"


def test_20_amend_after_verdict_stales(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(), amend(minutes=20)], "seat-b": [review_pass()]})
    assert evaluate(tmp_path)["verdict_state"] == "stale-verdict"


def test_21_reclassify_after_verdict_stales(tmp_path: Path) -> None:
    write_lanes(
        tmp_path, {"seat-a": [declare(), reclassify(minutes=20)], "seat-b": [review_pass()]}
    )
    assert evaluate(tmp_path)["verdict_state"] == "stale-verdict"


def test_21b_reclassify_reason_required(tmp_path: Path) -> None:
    bad = reclassify(minutes=20)
    del bad["reason"]
    write_lanes(tmp_path, {"seat-a": [declare(), bad]})
    assert lint_lanes(tmp_path, now=NOW)["gates"][GATE_ID]["malformed_count"] == 1


def test_22_fresh_reaffirming_pass_after_amendment_passes(tmp_path: Path) -> None:
    first = review_pass()
    second = review_pass()
    second["ts"] = ts(25)
    write_lanes(tmp_path, {"seat-a": [declare(), amend(minutes=20)], "seat-b": [first, second]})
    assert evaluate(tmp_path)["verdict_state"] == "passed"


def test_23_owner_attempts_pass_authority_malformed(tmp_path: Path) -> None:
    bad = review_pass()
    bad["actor"] = "seat-a"
    write_lanes(tmp_path, {"seat-a": [declare(), bad]})
    lint = lint_lanes(tmp_path, now=NOW)
    assert lint["lane_health"] == "degraded"
    assert lint["gates"][GATE_ID]["malformed_count"] == 1


def test_24_counterparty_attempts_amend_authority_malformed(tmp_path: Path) -> None:
    bad = amend()
    bad["actor"] = "seat-b"
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [bad]})
    assert lint_lanes(tmp_path, now=NOW)["gates"][GATE_ID]["malformed_count"] == 1


def test_25_joint_satisfaction_requires_both_validation_events(tmp_path: Path) -> None:
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_declare(), validate("owner", "seat-a")],
            "seat-b": [validate("counterparty", "seat-b")],
        },
    )
    assert evaluate(tmp_path)["validation_state"] == "complete"
    assert evaluate(tmp_path)["satisfaction"] == "satisfied"


def test_26_joint_missing_one_validation_incomplete_unsatisfied(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [joint_declare(), validate("owner", "seat-a")]})
    result = evaluate(tmp_path)
    assert result["validation_state"] == "owner-passed"
    assert result["satisfaction"] == "unsatisfied"


def test_27_validate_on_nonjoint_declaration_malformed(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(), validate("owner", "seat-a")]})
    assert lint_lanes(tmp_path, now=NOW)["gates"][GATE_ID]["malformed_count"] == 1


def test_28_scoped_operator_proceed_exact_binding_active_permit(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "operator": [operator_decision()]})
    result = evaluate(tmp_path)
    assert result["operator_state"] == "active-permit"
    assert result["satisfaction"] == "satisfied"


def test_29_expired_break_glass_override_unsatisfied(tmp_path: Path) -> None:
    decision = operator_decision(decision="break-glass-override", expires_at=ts(20))
    write_lanes(tmp_path, {"seat-a": [declare()], "operator": [decision]})
    result = evaluate(tmp_path)
    assert result["operator_state"] == "expired"
    assert result["satisfaction"] == "unsatisfied"


def test_30_operator_decision_artifact_movement_out_of_scope(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "operator": [operator_decision()]})
    result = evaluate(tmp_path, git_binding(head=OTHER_SHA))
    assert result["operator_state"] == "out-of-scope"


def test_31_duplicate_declare_conflicted(tmp_path: Path) -> None:
    second = declare()
    second["ts"] = ts(2)
    write_lanes(tmp_path, {"seat-a": [declare(), second]})
    assert evaluate(tmp_path)["declaration_validity"] == "conflicted"


def test_32_id_reuse_after_close_conflicted(tmp_path: Path) -> None:
    second = declare()
    second["ts"] = ts(25)
    write_lanes(tmp_path, {"seat-a": [declare(), close(ts=ts(20)), second]})
    assert evaluate(tmp_path)["declaration_validity"] == "conflicted"


def test_33_cross_lane_same_timestamp_order_is_deterministic(tmp_path: Path) -> None:
    c = comment()
    c["ts"] = ts(0)
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [c]})
    result = evaluate(tmp_path)
    order = [(event["actor"], event["type"]) for event in result["events"]]
    assert order == sorted(order, key=lambda item: item[0])


def test_34_timeout_boundary_exact_respond_by_still_within_window(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()]})
    result = evaluate_gate(
        tmp_path, GATE_ID, git_binding(), "before-push", now=NOW + timedelta(minutes=60)
    )
    assert result["timeout_state"] == "within-window"
    result_after = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=60, seconds=1),
    )
    assert result_after["timeout_state"] == "expired-red-pause"


def test_35_voluntary_no_red_line_counterseat_yellow_can_degraded_proceed(tmp_path: Path) -> None:
    voluntary = declare(red_lines=[], materiality=None, timeout_mode="yellow-proceed")
    voluntary.pop("materiality", None)
    write_lanes(tmp_path, {"seat-a": [voluntary]})
    result = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=61),
    )
    assert result["satisfaction"] == "satisfied"


def test_36_material_redline_counterseat_yellow_is_malformed(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(timeout_mode="yellow-proceed")]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_37_invalid_or_non_z_timestamp_malformed(tmp_path: Path) -> None:
    bad = declare(ts="2026-11-28T12:00:00+00:00")
    write_lanes(tmp_path, {"seat-a": [bad]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_38_future_timestamp_beyond_skew_malformed(tmp_path: Path) -> None:
    bad = declare(ts=(NOW + timedelta(seconds=301)).isoformat().replace("+00:00", "Z"))
    write_lanes(tmp_path, {"seat-a": [bad]})
    result = evaluate_gate(tmp_path, GATE_ID, git_binding(), "before-push", now=NOW)
    assert result["declaration_validity"] == "malformed-not-a-gate"


def test_39_noncanonical_json_line_is_degraded(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()]})
    lane = tmp_path / "lanes" / "seat-a.jsonl"
    event = json.loads(lane.read_text().strip())
    lane.write_text(json.dumps(event, ensure_ascii=False) + "\n", encoding="utf-8")
    assert lint_lanes(tmp_path, now=NOW)["lane_health"] == "degraded"


def test_40_empty_artifact_refs_valid_missing_malformed(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()]})
    assert lint_lanes(tmp_path, now=NOW)["lane_health"] == "ok"
    bad = declare()
    del bad["artifact_refs"]
    write_lanes(tmp_path, {"seat-a": [bad]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_42_close_after_verdict_preserves_evidence_and_closure(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(), close(ts=ts(20))], "seat-b": [review_pass()]})
    result = evaluate(tmp_path)
    assert result["closure_state"] == "closed-completed"
    assert result["verdict_state"] == "passed"
    assert result["satisfaction"] == "not-required"


def test_43_multi_party_or_extra_participants_malformed(tmp_path: Path) -> None:
    bad = declare(owner=["seat-a", "seat-c"])
    write_lanes(tmp_path, {"seat-a": [bad]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_44_status_field_forbidden(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(status="passed")]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_45_lint_mode_emits_no_satisfaction_claim(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_pass()]})
    lint = lint_lanes(tmp_path, now=NOW)
    assert "satisfaction" not in lint
    assert "satisfaction" not in lint["gates"][GATE_ID]


def test_45b_evaluation_requires_time_binding_and_transition(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_pass()]})
    with pytest.raises(TypeError):
        evaluate_gate(tmp_path, GATE_ID, git_binding(), "before-push")  # type: ignore[call-arg]


def test_46_one_fresh_validation_pass_plus_one_stale_reports_stale(tmp_path: Path) -> None:
    stale_binding = git_binding(head=OTHER_SHA)
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_declare(), validate("owner", "seat-a")],
            "seat-b": [validate("counterparty", "seat-b", stale_binding)],
        },
    )
    assert evaluate(tmp_path)["validation_state"] == "stale"


def test_47_consult_comment_then_reclassify_is_historical_not_satisfying(tmp_path: Path) -> None:
    write_lanes(
        tmp_path,
        {
            "seat-a": [consult_declare(), reclassify(minutes=20)],
            "seat-b": [comment()],
        },
    )
    result = evaluate(tmp_path)
    assert result["consult_response_fresh"] is False
    assert result["satisfaction"] == "unsatisfied"


@pytest.mark.parametrize(
    "path_shape",
    ["relative", "dot", "dotdot", "trailing-slash", "symlink-spelling", "uri"],
)
def test_48_noncanonical_file_digest_path_malformed(tmp_path: Path, path_shape: str) -> None:
    artifact = tmp_path / "runbook.md"
    artifact.write_text("runbook", encoding="utf-8")
    binding = file_binding(artifact)
    canonical = binding["path"]
    if path_shape == "relative":
        binding["path"] = "relative/runbook.md"
    elif path_shape == "dot":
        binding["path"] = f"{tmp_path}/./runbook.md"
    elif path_shape == "dotdot":
        binding["path"] = str(tmp_path / "subdir" / ".." / "runbook.md")
    elif path_shape == "trailing-slash":
        binding["path"] = canonical + "/"
    elif path_shape == "symlink-spelling":
        link = tmp_path / "linked-runbook.md"
        link.symlink_to(artifact)
        binding["path"] = str(link)
    elif path_shape == "uri":
        binding["path"] = "file://" + canonical
    write_lanes(tmp_path, {"seat-a": [declare(artifact_binding=binding)]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_import_boundary_collab_gate_is_pure_evidence_library() -> None:
    package = Path(__file__).parents[1] / "src" / "diploid_mesh" / "collab_gate"
    forbidden = (
        "diploid_mesh.mcp",
        "diploid_mesh.config",
        "diploid_mesh.prompt",
        "diploid_mesh.plugin",
    )
    offenders: list[str] = []
    for path in package.glob("*.py"):
        for line in path.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped.startswith(("import diploid_mesh.", "from diploid_mesh.")) and any(
                stripped.startswith((f"import {name}", f"from {name}")) for name in forbidden
            ):
                offenders.append(f"{path.name}:{line}")
    assert offenders == []


def test_reclassify_cannot_launder_material_redline_into_yellow_proceed(tmp_path: Path) -> None:
    voluntary = declare(red_lines=[], timeout_mode="yellow-proceed")
    voluntary.pop("materiality", None)
    laundering = reclassify(
        minutes=20,
        changes={"red_lines": ["privacy"], "materiality": "privacy is now material"},
    )
    write_lanes(tmp_path, {"seat-a": [voluntary, laundering]})
    lint = lint_lanes(tmp_path, now=NOW + timedelta(minutes=30))
    assert lint["gates"][GATE_ID]["malformed_count"] == 1
    result = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=61),
    )
    assert result["satisfaction"] == "satisfied"


def test_validate_before_joint_reclassification_is_malformed(tmp_path: Path) -> None:
    early = validate("owner", "seat-a")
    early["ts"] = ts(5)
    joint_reclassify = reclassify(minutes=8, changes={"involvement": "joint", "red_lines": []})
    owner_validation = validate("owner", "seat-a")
    owner_validation["ts"] = ts(12)
    counter_validation = validate("counterparty", "seat-b")
    counter_validation["ts"] = ts(13)
    write_lanes(
        tmp_path,
        {
            "seat-a": [declare(), early, joint_reclassify, owner_validation],
            "seat-b": [counter_validation],
        },
    )
    lint = lint_lanes(tmp_path, now=NOW + timedelta(minutes=30))
    assert lint["gates"][GATE_ID]["malformed_count"] == 1
    result = evaluate(tmp_path)
    assert result["validation_state"] == "complete"
    assert result["satisfaction"] == "satisfied"


def test_evaluation_rejects_malformed_binding_and_unprotected_transition(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()]})
    with pytest.raises(ValueError, match="artifact_binding"):
        evaluate_gate(tmp_path, GATE_ID, {"kind": "git-range"}, "before-push", now=NOW)
    with pytest.raises(ValueError, match="protected transition"):
        evaluate_gate(tmp_path, GATE_ID, git_binding(), "none", now=NOW)


def test_manifest_rejects_symlink(tmp_path: Path) -> None:
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    target = bundle / "target.txt"
    target.write_text("target", encoding="utf-8")
    (bundle / "link.txt").symlink_to(target)
    with pytest.raises(ValueError, match="symlinks"):
        sha256_manifest_v1(bundle)


def test_canonical_json_unicode_is_unescaped_and_compact() -> None:
    assert canonical_json_line({"z": "é", "a": 1}) == '{"a":1,"z":"é"}\n'.encode()


def test_whitespace_only_required_string_is_malformed(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare(subject="   ")]})
    assert evaluate(tmp_path)["declaration_validity"] == "malformed-not-a-gate"


def test_non_expiring_operator_decision_requires_rationale(tmp_path: Path) -> None:
    decision = operator_decision(expires_at=None, non_expiring_rationale=None)
    write_lanes(tmp_path, {"seat-a": [declare()], "operator": [decision]})
    assert (
        lint_lanes(tmp_path, now=NOW + timedelta(minutes=30))["gates"][GATE_ID]["malformed_count"]
        == 1
    )


def test_stale_later_verdict_does_not_supersede_fresh_exact_earlier_verdict(tmp_path: Path) -> None:
    moved = git_binding(head=OTHER_SHA)
    exact_pass = review_pass()
    mismatched_block = review_block(moved)
    mismatched_block["ts"] = ts(20)
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [exact_pass, mismatched_block]})
    result = evaluate(tmp_path)
    assert result["verdict_state"] == "passed"
    assert result["satisfaction"] == "satisfied"


def test_validation_exact_binding_becomes_fresh_again_when_artifact_returns(tmp_path: Path) -> None:
    binding = git_binding()
    moved = git_binding(head=OTHER_SHA)
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_declare(binding), validate("owner", "seat-a", binding)],
            "seat-b": [validate("counterparty", "seat-b", binding)],
        },
    )
    assert evaluate(tmp_path, binding)["validation_state"] == "complete"
    assert evaluate(tmp_path, moved)["validation_state"] == "stale"
    assert evaluate(tmp_path, binding)["validation_state"] == "complete"


def test_missing_gate_reports_missing_and_unsatisfied(tmp_path: Path) -> None:
    result = evaluate(tmp_path)
    assert result["declaration_validity"] == "missing"
    assert result["satisfaction"] == "unsatisfied"


def test_orphan_review_before_declaration_is_malformed_and_not_evidence(tmp_path: Path) -> None:
    orphan = review_pass()
    orphan["ts"] = ts(-5)
    write_lanes(tmp_path, {"seat-b": [orphan], "seat-a": [declare()]})
    result = evaluate(tmp_path)
    assert result["lane_health"] == "degraded"
    assert result["verdict_state"] == "none"
    assert result["satisfaction"] == "unsatisfied"


def test_rebut_does_not_erase_block(tmp_path: Path) -> None:
    rebut = {
        **base_fields("seat-a", 20),
        "type": "rebut",
        "responds_to": "block",
        "evidence": "owner evidence",
        "reason": "disagreement recorded",
    }
    write_lanes(tmp_path, {"seat-a": [declare(), rebut], "seat-b": [review_block()]})
    result = evaluate(tmp_path)
    assert result["verdict_state"] == "blocked"
    assert result["satisfaction"] == "unsatisfied"


def test_fresh_pass_after_block_supersedes_for_same_binding(tmp_path: Path) -> None:
    later_pass = review_pass()
    later_pass["ts"] = ts(25)
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_block(), later_pass]})
    assert evaluate(tmp_path)["verdict_state"] == "passed"


def test_operator_stop_forbids_even_with_fresh_pass(tmp_path: Path) -> None:
    stop = operator_decision(decision="arbitrated-stop")
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [review_pass()], "operator": [stop]})
    result = evaluate(tmp_path)
    assert result["operator_state"] == "active-forbid"
    assert result["satisfaction"] == "unsatisfied"


def test_validation_fail_dominates_until_later_exact_pass(tmp_path: Path) -> None:
    owner_fail = validate("owner", "seat-a", result="fail")
    owner_later_pass = validate("owner", "seat-a", result="pass")
    owner_later_pass["ts"] = ts(15)
    counter_pass = validate("counterparty", "seat-b")
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_declare(), owner_fail, owner_later_pass],
            "seat-b": [counter_pass],
        },
    )
    assert evaluate(tmp_path)["validation_state"] == "complete"


def test_validation_fail_without_later_pass_reports_failed(tmp_path: Path) -> None:
    owner_fail = validate("owner", "seat-a", result="fail")
    counter_pass = validate("counterparty", "seat-b")
    write_lanes(
        tmp_path,
        {"seat-a": [joint_declare(), owner_fail], "seat-b": [counter_pass]},
    )
    assert evaluate(tmp_path)["validation_state"] == "failed"


def test_consult_amend_does_not_stale_comment_satisfaction(tmp_path: Path) -> None:
    write_lanes(
        tmp_path,
        {"seat-a": [consult_declare(), amend(minutes=20)], "seat-b": [comment()]},
    )
    result = evaluate(tmp_path)
    assert result["consult_response_fresh"] is True
    assert result["satisfaction"] == "satisfied"


def test_reclassification_can_update_timeout_posture(tmp_path: Path) -> None:
    extension = reclassify(minutes=20, changes={"respond_by": ts(120)})
    write_lanes(tmp_path, {"seat-a": [declare(), extension]})
    result = evaluate_gate(
        tmp_path,
        GATE_ID,
        git_binding(),
        "before-push",
        now=NOW + timedelta(minutes=61),
    )
    assert result["timeout_state"] == "within-window"


def test_malformed_event_does_not_erase_other_valid_evidence(tmp_path: Path) -> None:
    bad_comment = comment(note="")
    bad_comment["ts"] = ts(15)
    later_pass = review_pass()
    later_pass["ts"] = ts(20)
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [bad_comment, later_pass]})
    result = evaluate(tmp_path)
    assert result["lane_health"] == "degraded"
    assert result["verdict_state"] == "passed"
    assert result["satisfaction"] == "satisfied"


def test_close_outcomes_map_to_independent_closure_states(tmp_path: Path) -> None:
    abandoned = close(outcome="abandoned", ts=ts(20))
    write_lanes(tmp_path, {"seat-a": [declare(), abandoned]})
    assert evaluate(tmp_path)["closure_state"] == "closed-abandoned"


def test_escalation_operator_resolution_and_moot_close_states(tmp_path: Path) -> None:
    decision = operator_decision()
    decision["ts"] = ts(25)
    write_lanes(
        tmp_path,
        {"seat-a": [declare(), escalate(), close(ts=ts(28))], "operator": [decision]},
    )
    assert evaluate(tmp_path)["escalation_state"] == "moot-closed"


def test_pass_missing_residual_risks_is_malformed(tmp_path: Path) -> None:
    bad = review_pass()
    del bad["residual_risks"]
    write_lanes(tmp_path, {"seat-a": [declare()], "seat-b": [bad]})
    assert (
        lint_lanes(tmp_path, now=NOW + timedelta(minutes=30))["gates"][GATE_ID]["malformed_count"]
        == 1
    )


def test_nonstandard_json_constant_is_corrupt_not_a_fold_crash(tmp_path: Path) -> None:
    lane_dir = tmp_path / "lanes"
    lane_dir.mkdir()
    (lane_dir / "seat-a.jsonl").write_bytes(b"NaN\n")
    result = evaluate(tmp_path)
    assert result["lane_health"] == "corrupt"
    assert result["satisfaction"] == "unknown"


def test_lone_surrogate_string_is_degraded_not_a_fold_crash(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [declare()]})
    lane = tmp_path / "lanes" / "seat-a.jsonl"
    event = json.loads(lane.read_text().strip())
    event["subject"] = "\ud800"
    lane.write_text(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")
    result = evaluate(tmp_path)
    assert result["lane_health"] == "degraded"


def test_seat_policy_rejects_non_pairwise_or_inconsistent_configuration() -> None:
    from diploid_mesh.collab_gate.schema import SeatPolicy

    with pytest.raises(ValueError, match="exactly two peer seats"):
        SeatPolicy(
            seats=frozenset({"seat-a", "operator"}),
            peer_seats=frozenset({"seat-a"}),
            operator_seat="operator",
        )
    with pytest.raises(ValueError, match="operator seat must be distinct"):
        SeatPolicy(
            seats=frozenset({"seat-a", "seat-b", "operator"}),
            peer_seats=frozenset({"seat-a", "operator"}),
            operator_seat="operator",
        )
    with pytest.raises(ValueError, match="lane-safe"):
        SeatPolicy(
            seats=frozenset({"Seat-A", "seat-b", "operator"}),
            peer_seats=frozenset({"Seat-A", "seat-b"}),
            operator_seat="operator",
        )


def test_file_digest_binding_helper_canonicalizes_input_spelling(tmp_path: Path) -> None:
    from diploid_mesh.collab_gate.canon import file_digest_binding

    artifact = tmp_path / "runbook.md"
    artifact.write_text("runbook", encoding="utf-8")
    link = tmp_path / "linked-runbook.md"
    link.symlink_to(artifact)
    binding = file_digest_binding(link)
    assert binding["path"] == os.path.realpath(artifact)
    assert binding["sha256"] == sha256_hex(b"runbook")


def test_artifact_digest_binding_helper_uses_selected_profile(tmp_path: Path) -> None:
    from diploid_mesh.collab_gate.canon import artifact_digest_binding

    artifact = tmp_path / "bundle.txt"
    artifact.write_text("bundle", encoding="utf-8")
    binding = artifact_digest_binding("bundle", artifact, "sha256-file-bytes")
    assert binding == {
        "kind": "artifact-digest",
        "artifact_ref": "bundle",
        "digest_profile": "sha256-file-bytes",
        "sha256": sha256_hex(b"bundle"),
    }


@pytest.mark.parametrize("involvement", ["alone", "notify", "consult"])
def test_red_line_declaration_below_counter_seat_is_malformed(
    tmp_path: Path, involvement: str
) -> None:
    event = declare(involvement=involvement)
    if involvement in {"alone", "notify"}:
        event.pop("respond_by", None)
        event.pop("timeout_mode", None)
    write_lanes(tmp_path, {"seat-a": [event]})
    result = evaluate(tmp_path)
    assert result["declaration_validity"] == "malformed-not-a-gate"
    assert result["satisfaction"] == "unsatisfied"


def test_empty_red_line_consult_remains_valid_materiality_discovery(tmp_path: Path) -> None:
    write_lanes(tmp_path, {"seat-a": [consult_declare()], "seat-b": [comment()]})
    result = evaluate(tmp_path, binding=None)
    assert result["declaration_validity"] == "valid"
    assert result["satisfaction"] == "satisfied"


def test_reclassify_to_consult_while_red_lines_remain_is_malformed(tmp_path: Path) -> None:
    bad_reclassify = reclassify(minutes=6, changes={"involvement": "consult"})
    write_lanes(tmp_path, {"seat-a": [declare(), bad_reclassify]})
    lint = lint_lanes(tmp_path, now=NOW + timedelta(minutes=30))
    assert lint["gates"][GATE_ID]["malformed_count"] == 1
    assert any(
        "below counter-seat" in error
        for error in lint["gates"][GATE_ID]["malformed_events"][0]["errors"]
    )


def test_joint_red_lines_require_both_pass_and_complete_validation(tmp_path: Path) -> None:
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_redline_declare(), validate("owner", "seat-a")],
            "seat-b": [validate("counterparty", "seat-b")],
        },
    )
    result = evaluate(tmp_path)
    assert result["validation_state"] == "complete"
    assert result["verdict_state"] == "none"
    assert result["satisfaction"] == "unsatisfied"


def test_joint_red_line_pass_is_valid_and_completes_satisfaction(tmp_path: Path) -> None:
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_redline_declare(), validate("owner", "seat-a")],
            "seat-b": [validate("counterparty", "seat-b"), review_pass()],
        },
    )
    result = evaluate(tmp_path)
    assert result["validation_state"] == "complete"
    assert result["verdict_state"] == "passed"
    assert result["satisfaction"] == "satisfied"
    assert result["declaration_validity"] == "valid"


def test_joint_empty_red_lines_keep_validation_only_satisfaction(tmp_path: Path) -> None:
    write_lanes(
        tmp_path,
        {
            "seat-a": [joint_declare(), validate("owner", "seat-a")],
            "seat-b": [validate("counterparty", "seat-b")],
        },
    )
    result = evaluate(tmp_path)
    assert result["validation_state"] == "complete"
    assert result["verdict_state"] == "none"
    assert result["satisfaction"] == "satisfied"
