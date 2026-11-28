"""Tests for collab-gate lane append, per-seat backup, surface init, and CLI."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from diploid_mesh.collab_gate.canon import canonical_json_line, sha256_hex
from diploid_mesh.collab_gate.lane import (
    EMPTY_SHA256,
    append_event,
    init_surface,
    verify_backup,
)
from diploid_mesh.collab_gate.schema import format_z_timestamp, utc_now

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)


def ts(minutes: int = 0) -> str:
    return (NOW + timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z")


def escalate(
    actor: str = "seat-a", gate_id: str = "cg-2026-11-28-lane", *, live: bool = False
) -> dict[str, Any]:
    return {
        "schema": "collab-gate/1",
        "type": "escalate",
        "id": gate_id,
        "ts": format_z_timestamp(utc_now()) if live else ts(),
        "actor": actor,
        "question": "may we proceed?",
        "reason": "test escalation",
    }


@pytest.fixture()
def surface(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    root.mkdir()
    backup.mkdir()
    init_surface(root, backup)
    return root, backup


def lane_path(root: Path, seat: str = "seat-a") -> Path:
    return root / "lanes" / f"{seat}.jsonl"


def mirror_path(backup: Path, seat: str = "seat-a") -> Path:
    return backup / "mirror" / f"{seat}.jsonl"


def anchor_path(backup: Path, seat: str = "seat-a") -> Path:
    return backup / "anchors" / f"{seat}.jsonl"


def test_init_surface_creates_per_seat_layout(tmp_path: Path) -> None:
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    receipt = init_surface(root, backup)
    assert receipt["backup"]["backup_state"] == "ok"
    for seat in ("seat-a", "seat-b", "operator"):
        assert lane_path(root, seat).read_bytes() == b""
        assert mirror_path(backup, seat).read_bytes() == b""
        assert anchor_path(backup, seat).read_bytes() == b""
    assert (root / "lanes" / ".gitignore").read_text() == "*\n"
    # realpath receipt prints both spellings when they differ
    assert receipt["root"] == os.path.realpath(root)
    assert receipt["root_input"] == os.fspath(root)


def test_init_surface_is_idempotent(tmp_path: Path) -> None:
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    root.mkdir()
    backup.mkdir()
    first = init_surface(root, backup)
    second = init_surface(root, backup)
    assert first["backup"]["backup_state"] == second["backup"]["backup_state"] == "ok"


def test_append_event_happy_path_mirror_anchor_chain(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    receipt = append_event(root, backup, escalate(), now=NOW)
    assert receipt["appended"] is True
    assert receipt["backup_state"] == "ok"
    assert receipt["backup_errors"] == []

    lane_bytes = lane_path(root).read_bytes()
    assert lane_bytes == mirror_path(backup).read_bytes()

    row = json.loads(lane_bytes.decode())
    assert row["lane_parent_sha"] == EMPTY_SHA256
    assert row["actor"] == "seat-a"

    anchor_rows = anchor_path(backup).read_text().splitlines()
    assert len(anchor_rows) == 1
    anchor = json.loads(anchor_rows[0])
    assert anchor["schema"] == "collab-gate-anchor/1"
    assert anchor["seat"] == "seat-a"
    assert anchor["previous_anchor_sha256"] == EMPTY_SHA256
    assert anchor["lane_sha256"] == sha256_hex(lane_bytes)
    assert anchor["mirror_sha256"] == sha256_hex(lane_bytes)
    assert anchor["appended_line_sha256"] == receipt["appended_line_sha256"]
    assert verify_backup(root, backup)["backup_state"] == "ok"


def test_append_event_chains_anchor_rows(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    append_event(root, backup, escalate(gate_id="cg-2026-11-28-one"), now=NOW)
    append_event(root, backup, escalate(gate_id="cg-2026-11-28-two"), now=NOW)

    rows = anchor_path(backup).read_bytes().splitlines()
    assert len(rows) == 2
    first, second = (json.loads(row) for row in rows)
    # previous-anchor-sha256 = sha256 of the previous canonical anchor row bytes
    assert second["previous_anchor_sha256"] == sha256_hex(rows[0] + b"\n")
    assert first["previous_anchor_sha256"] == EMPTY_SHA256

    # lane_parent_sha chains across lane events too
    lane_rows = lane_path(root).read_bytes().splitlines()
    first_event = json.loads(lane_rows[0])
    second_event = json.loads(lane_rows[1])
    assert second_event["lane_parent_sha"] == sha256_hex(lane_rows[0] + b"\n")
    assert first_event["lane_parent_sha"] == EMPTY_SHA256


def test_append_event_injects_parent_sha_without_callers_help(
    surface: tuple[Path, Path],
) -> None:
    root, backup = surface
    event = escalate()
    assert "lane_parent_sha" not in event
    receipt = append_event(root, backup, event, now=NOW)
    assert receipt["appended"] is True
    row = json.loads(lane_path(root).read_text().strip())
    assert row["lane_parent_sha"] == EMPTY_SHA256


def test_append_event_rejects_stale_supplied_parent(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    append_event(root, backup, escalate(), now=NOW)
    stale = escalate(gate_id="cg-2026-11-28-stale")
    stale["lane_parent_sha"] = EMPTY_SHA256
    with pytest.raises(ValueError, match="stale"):
        append_event(root, backup, stale, now=NOW)
    # nothing was appended by the rejected write
    assert len(lane_path(root).read_bytes().splitlines()) == 1


def test_append_event_rejects_invalid_event_before_any_write(
    surface: tuple[Path, Path],
) -> None:
    root, backup = surface
    bad = escalate()
    bad["unexpected_field"] = "malformed"
    with pytest.raises(ValueError):
        append_event(root, backup, bad, now=NOW)
    assert lane_path(root).read_bytes() == b""
    assert mirror_path(backup).read_bytes() == b""
    assert anchor_path(backup).read_bytes() == b""


def test_append_event_rejects_actor_outside_seat_policy(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    with pytest.raises(ValueError, match="seat policy"):
        append_event(root, backup, escalate(actor="intruder"), now=NOW)


def test_append_event_rejects_future_timestamp(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    future = escalate()
    future["ts"] = ts(10)
    with pytest.raises(ValueError, match="future-dated"):
        append_event(root, backup, future, now=NOW)


def test_degraded_backup_still_appends_and_reports(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    # sabotage the mirror path so the mirror append fails after the lane write
    mirror_path(backup).unlink()
    mirror_path(backup).mkdir()
    receipt = append_event(root, backup, escalate(), now=NOW)
    assert receipt["appended"] is True
    assert receipt["backup_state"] == "degraded"
    assert receipt["backup_errors"]
    # lane content is intact; backup is honestly degraded rather than silently lost
    assert len(lane_path(root).read_bytes().splitlines()) == 1


def test_verify_backup_detects_mirror_tampering(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    append_event(root, backup, escalate(), now=NOW)
    with open(mirror_path(backup), "ab") as handle:
        handle.write(b"corruption")
    report = verify_backup(root, backup)
    assert report["backup_state"] == "degraded"
    assert any("seat-a" in error for error in report["errors"])


def test_verify_backup_detects_anchor_tampering(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    append_event(root, backup, escalate(), now=NOW)
    anchor = anchor_path(backup)
    rows = anchor.read_text().splitlines()
    first = json.loads(rows[0])
    first["lane_sha256"] = "0" * 64
    anchor.write_text(canonical_json_line(first).decode())
    report = verify_backup(root, backup)
    assert report["backup_state"] == "degraded"


def test_verify_backup_ok_on_empty_initialized_surface(surface: tuple[Path, Path]) -> None:
    root, backup = surface
    assert verify_backup(root, backup)["backup_state"] == "ok"


def run_cli(
    *args: str, env_extra: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, "-m", "diploid_mesh.collab_gate.cli", *args],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


def test_cli_init_and_append_round_trip(tmp_path: Path) -> None:
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    root.mkdir()
    backup.mkdir()
    env = {"COLLAB_GATE_ROOT": os.fspath(root), "COLLAB_GATE_BACKUP_ROOT": os.fspath(backup)}

    init = run_cli("init", env_extra=env)
    assert init.returncode == 0, init.stderr
    init_receipt = json.loads(init.stdout)
    assert init_receipt["backup"]["backup_state"] == "ok"

    event_file = tmp_path / "event.json"
    event_file.write_text(json.dumps(escalate(live=True)))
    append = run_cli("append", "--event-file", os.fspath(event_file), env_extra=env)
    assert append.returncode == 0, append.stderr
    receipt = json.loads(append.stdout)
    assert receipt["appended"] is True
    assert receipt["backup_state"] == "ok"
    # receipts print both the input spelling and the canonical realpath spelling
    assert receipt["root_input"] == os.fspath(root)
    assert receipt["root"] == os.path.realpath(root)

    verify = run_cli("backup-check", env_extra=env)
    assert verify.returncode == 0, verify.stderr
    assert json.loads(verify.stdout)["backup_state"] == "ok"


def test_cli_append_rejects_malformed_event(tmp_path: Path) -> None:
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    root.mkdir()
    backup.mkdir()
    env = {"COLLAB_GATE_ROOT": os.fspath(root), "COLLAB_GATE_BACKUP_ROOT": os.fspath(backup)}
    assert run_cli("init", env_extra=env).returncode == 0

    bad = escalate()
    bad["type"] = "not-a-type"
    event_file = tmp_path / "bad.json"
    event_file.write_text(json.dumps(bad))
    result = run_cli("append", "--event-file", os.fspath(event_file), env_extra=env)
    assert result.returncode != 0
    assert lane_path(root).read_bytes() == b""


def test_cli_reports_error_when_surface_uninitialized(tmp_path: Path) -> None:
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    root.mkdir()
    backup.mkdir()
    env = {"COLLAB_GATE_ROOT": os.fspath(root), "COLLAB_GATE_BACKUP_ROOT": os.fspath(backup)}
    event_file = tmp_path / "event.json"
    event_file.write_text(json.dumps(escalate(live=True)))
    result = run_cli("append", "--event-file", os.fspath(event_file), env_extra=env)
    assert result.returncode != 0
