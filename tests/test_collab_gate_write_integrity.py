"""Integration fault probes for the collab-gate write path.

These tests cover the negotiated append/read-back and backup corruption vectors
rather than the happy-path lane/CLI surface.
"""

from __future__ import annotations

import json
import os
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

import diploid_mesh.collab_gate.lane as lane_module
from diploid_mesh.collab_gate.lane import SurfaceError, append_event, init_surface, verify_backup

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
TS = NOW.isoformat().replace("+00:00", "Z")


def event(gate_id: str = "cg-2026-11-28-write-integrity") -> dict[str, Any]:
    return {
        "schema": "collab-gate/1",
        "type": "escalate",
        "id": gate_id,
        "ts": TS,
        "actor": "seat-a",
        "question": "write integrity probe",
        "reason": "acceptance vector probe",
    }


@pytest.fixture()
def surface(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    init_surface(root, backup)
    return root, backup


def lane_path(root: Path) -> Path:
    return root / "lanes" / "seat-a.jsonl"


def test_lane_read_back_mismatch_is_not_a_canonical_append(
    surface: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    root, backup = surface
    lane = lane_path(root)
    real_append = lane_module._append_exact_line

    def corrupting_append(path: Path, line: bytes) -> tuple[bytes, bytes, bool]:
        before, after, ok = real_append(path, line)
        if path == lane:
            with open(path, "ab") as handle:
                handle.write(b"torn-corruption\n")
                handle.flush()
                os.fsync(handle.fileno())
            return before, path.read_bytes(), False
        return before, after, ok

    monkeypatch.setattr(lane_module, "_append_exact_line", corrupting_append)
    receipt = append_event(root, backup, event(), now=NOW)
    assert receipt["appended"] is False
    assert receipt["backup_state"] == "degraded"
    assert receipt["failing_stage"] == "lane-read-back"
    assert b"torn-corruption\n" in lane.read_bytes()
    assert verify_backup(root, backup)["backup_state"] == "degraded"


@pytest.mark.parametrize(
    "corrupt_line",
    [
        b'{"schema":"collab-gate-anchor/1","x":NaN}\n',
        b'{"schema":"collab-gate-anchor/1","x":"\\ud800"}\n',
    ],
)
def test_nonstandard_anchor_json_is_corruption_not_verifier_crash(
    surface: tuple[Path, Path], corrupt_line: bytes
) -> None:
    root, backup = surface
    (backup / "anchors" / "seat-a.jsonl").write_bytes(corrupt_line)
    report = verify_backup(root, backup)
    assert report["backup_state"] == "degraded"
    assert report["seats"]["seat-a"]["errors"]


def test_same_seat_lane_and_mirror_order_survive_concurrent_appends(
    surface: tuple[Path, Path],
) -> None:
    root, backup = surface
    errors: list[ValueError | TypeError | SurfaceError | OSError] = []
    barrier = threading.Barrier(3)

    def write(index: int) -> None:
        try:
            barrier.wait()
            append_event(root, backup, event(f"cg-2026-11-28-concurrent-{index}"), now=NOW)
        except (
            ValueError,
            TypeError,
            SurfaceError,
            OSError,
        ) as exc:  # pragma: no cover - diagnostic path
            errors.append(exc)

    threads = [threading.Thread(target=write, args=(index,)) for index in range(2)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join()

    assert errors == []
    lane_lines = lane_path(root).read_bytes().splitlines(keepends=True)
    mirror_lines = (backup / "mirror" / "seat-a.jsonl").read_bytes().splitlines(keepends=True)
    assert len(lane_lines) == 2
    assert lane_lines == mirror_lines
    assert verify_backup(root, backup)["backup_state"] == "ok"


def test_anchor_append_failure_is_loud_and_degraded(
    surface: tuple[Path, Path],
) -> None:
    root, backup = surface
    anchor = backup / "anchors" / "seat-a.jsonl"
    anchor.chmod(0o444)
    try:
        receipt = append_event(root, backup, event(), now=NOW)
    finally:
        anchor.chmod(0o644)
    assert receipt["appended"] is True
    assert receipt["backup_state"] == "degraded"
    assert receipt["failing_stage"] == "anchor-append"
    assert receipt["backup_errors"]
    assert lane_path(root).read_bytes() == (backup / "mirror" / "seat-a.jsonl").read_bytes()
    assert verify_backup(root, backup)["backup_state"] == "degraded"


def test_canonical_lane_events_remain_jsonl_after_successful_append(
    surface: tuple[Path, Path],
) -> None:
    root, backup = surface
    receipt = append_event(root, backup, event(), now=NOW)
    assert receipt["appended"] is True
    lines = lane_path(root).read_bytes().splitlines(keepends=True)
    assert len(lines) == 1
    assert lines[0].endswith(b"\n")
    json.loads(lines[0].decode("utf-8"))
