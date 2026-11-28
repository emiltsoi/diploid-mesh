"""Lane append, per-seat backup, and surface initialization for collab-gate."""

from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Iterable, Iterator
from contextlib import ExitStack, contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from diploid_mesh.collab_gate.canon import (
    ANCHOR_SCHEMA,
    SHA256_RE,
    canonical_json_line,
    sha256_hex,
)
from diploid_mesh.collab_gate.schema import (
    DEFAULT_SEAT_POLICY,
    SeatPolicy,
    format_z_timestamp,
    parse_z_timestamp,
    utc_now,
    validate_event_structural,
)

EMPTY_SHA256 = sha256_hex(b"")
APPEND_RECEIPT_SCHEMA = "collab-gate-append-receipt/1"
BACKUP_REPORT_SCHEMA = "collab-gate-backup/1"
INIT_REPORT_SCHEMA = "collab-gate-init/1"
ANCHOR_REQUIRED_FIELDS = {
    "schema",
    "ts",
    "seat",
    "lane_sha256",
    "lane_bytes",
    "mirror_sha256",
    "mirror_bytes",
    "appended_line_sha256",
    "receipt_id",
    "previous_anchor_sha256",
}


class SurfaceError(RuntimeError):
    """Raised when the lane/backup surface is missing or not usable."""


def seat_policy_from_seats(
    seats: Iterable[str] | None,
    *,
    operator_seat: str = "operator",
) -> SeatPolicy:
    """Build a deployment seat policy without hardcoding deployment names."""
    if seats is None:
        return DEFAULT_SEAT_POLICY
    seat_list = [seat.strip() for seat in seats if seat and seat.strip()]
    if operator_seat not in seat_list:
        seat_list.append(operator_seat)
    if len(set(seat_list)) != len(seat_list):
        raise ValueError("seat names must be distinct")
    peer_seats = frozenset(seat for seat in seat_list if seat != operator_seat)
    if len(peer_seats) < 2:
        raise ValueError("at least two peer seats are required")
    return SeatPolicy(
        seats=frozenset(seat_list),
        peer_seats=peer_seats,
        operator_seat=operator_seat,
    )


def _spellings(path: Path) -> dict[str, str]:
    """Return the input spelling and canonical realpath spelling for receipts."""
    return {"input": str(path), "canonical": os.path.realpath(path)}


def _gitignore_private(directory: Path, created: list[str]) -> None:
    """Keep machine-state files out of any enclosing git worktree."""
    ignore = directory / ".gitignore"
    if not ignore.exists():
        ignore.write_text("*\n")
        created.append(str(ignore))


def _lane_paths(root: Path, backup_root: Path, seat: str) -> dict[str, Path]:
    return {
        "lane": root / "lanes" / f"{seat}.jsonl",
        "lane_lock": root / "lanes" / f"{seat}.jsonl.lock",
        "mirror": backup_root / "mirror" / f"{seat}.jsonl",
        "mirror_lock": backup_root / "mirror" / f"{seat}.jsonl.lock",
        "anchor": backup_root / "anchors" / f"{seat}.jsonl",
        "anchor_lock": backup_root / "anchors" / f"{seat}.jsonl.lock",
    }


@contextmanager
def _locked(path: Path) -> Iterator[None]:
    with open(path, "a+b") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _require_file(path: Path, label: str) -> None:
    if not path.is_file():
        raise SurfaceError(f"{label} is missing or not a regular file: {path}")


def _append_exact_line(path: Path, line: bytes) -> tuple[bytes, bytes, bool]:
    before = path.read_bytes()
    with open(path, "ab") as handle:
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())
    after = path.read_bytes()
    ok = after == before + line
    return before, after, ok


def _sha256_field(value: Any) -> bool:
    return isinstance(value, str) and bool(SHA256_RE.fullmatch(value))


def _anchor_row_errors(row: Any, seat: str) -> list[str]:
    if not isinstance(row, dict):
        return ["anchor row must be a JSON object"]
    errors: list[str] = []
    missing = ANCHOR_REQUIRED_FIELDS - row.keys()
    unknown = row.keys() - ANCHOR_REQUIRED_FIELDS
    if missing:
        errors.append(f"anchor row missing fields: {sorted(missing)}")
    if unknown:
        errors.append(f"anchor row has unknown fields: {sorted(unknown)}")
    if row.get("schema") != ANCHOR_SCHEMA:
        errors.append(f"anchor row schema must be {ANCHOR_SCHEMA}")
    if parse_z_timestamp(row.get("ts")) is None:
        errors.append("anchor row ts must be a UTC Z timestamp")
    if row.get("seat") != seat:
        errors.append("anchor row seat does not match anchor filename")
    for field in (
        "lane_sha256",
        "mirror_sha256",
        "appended_line_sha256",
        "receipt_id",
        "previous_anchor_sha256",
    ):
        if not _sha256_field(row.get(field)):
            errors.append(f"anchor row {field} must be lowercase sha256 hex")
    for field in ("lane_bytes", "mirror_bytes"):
        if not isinstance(row.get(field), int) or row.get(field) < 0:
            errors.append(f"anchor row {field} must be a non-negative integer")
    return errors


def _parse_anchor_rows(data: bytes, seat: str) -> tuple[list[dict[str, Any]], list[str]]:
    rows: list[dict[str, Any]] = []
    errors: list[str] = []
    expected_previous = EMPTY_SHA256
    for seq, raw in enumerate(data.splitlines(keepends=True)):
        row: dict[str, Any] | None = None
        try:
            text = raw.decode("utf-8")
            parsed = json.loads(text.removesuffix("\n"))
            if isinstance(parsed, dict):
                row = parsed
            else:
                errors.append(f"anchor row {seq}: JSON value must be an object")
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            errors.append(f"anchor row {seq}: not valid canonical JSON: {exc}")
        if row is not None:
            try:
                canonical_row = canonical_json_line(row)
            except (ValueError, UnicodeEncodeError) as exc:
                errors.append(f"anchor row {seq}: not canonical JSON data: {exc}")
            else:
                if canonical_row != raw:
                    errors.append(f"anchor row {seq}: not canonical serialization")
            row_errors = _anchor_row_errors(row, seat)
            errors.extend(f"anchor row {seq}: {error}" for error in row_errors)
            if row.get("previous_anchor_sha256") != expected_previous:
                errors.append(f"anchor row {seq}: previous-anchor chain mismatch")
            rows.append(row)
        expected_previous = sha256_hex(raw)
    if data and not data.endswith(b"\n"):
        errors.append("anchor file has a torn final line")
    return rows, errors


def _anchor_chain_head(data: bytes, seat: str) -> tuple[str | None, list[str]]:
    lines = data.splitlines(keepends=True)
    rows, errors = _parse_anchor_rows(data, seat)
    if errors:
        return None, errors
    if not lines or not rows:
        return EMPTY_SHA256, []
    return sha256_hex(lines[-1]), []


def init_surface(
    root: str | Path,
    backup_root: str | Path,
    *,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
) -> dict[str, Any]:
    """Initialize the private machine surface without overwriting existing files."""
    root_path = Path(root).expanduser()
    backup_path = Path(backup_root).expanduser()
    created: list[str] = []
    for directory in (
        root_path / "lanes",
        root_path / "derived",
        backup_path / "mirror",
        backup_path / "anchors",
    ):
        if not directory.exists():
            directory.mkdir(parents=True)
            created.append(str(directory))
        elif not directory.is_dir():
            raise SurfaceError(f"surface directory is not a directory: {directory}")
    for directory in (root_path / "lanes", backup_path / "mirror", backup_path / "anchors"):
        _gitignore_private(directory, created)
    for seat in sorted(seat_policy.seats):
        paths = _lane_paths(root_path, backup_path, seat)
        for key in ("lane", "mirror", "anchor"):
            path = paths[key]
            if not path.exists():
                path.touch()
                created.append(str(path))
            elif not path.is_file():
                raise SurfaceError(f"surface file is not a regular file: {path}")
    root_spellings = _spellings(root_path)
    backup_spellings = _spellings(backup_path)
    return {
        "schema": INIT_REPORT_SCHEMA,
        "generated_at": format_z_timestamp(utc_now()),
        "root": root_spellings["canonical"],
        "root_input": root_spellings["input"],
        "backup_root": backup_spellings["canonical"],
        "backup_input": backup_spellings["input"],
        "seats": sorted(seat_policy.seats),
        "created": created,
        "backup": verify_backup(root_path, backup_path, seat_policy=seat_policy),
    }


def append_event(
    root: str | Path,
    backup_root: str | Path,
    event: dict[str, Any],
    *,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Append one event through the canonical lane/mirror/anchor write path.

    Validation failures raise ValueError before any write. The canonical lane is
    required; mirror/anchor failures after the lane write degrade backup health
    in the receipt rather than blocking the canonical append.
    """
    if not isinstance(event, dict):
        raise TypeError("event must be a JSON object")
    actor = event.get("actor")
    if not isinstance(actor, str) or not actor:
        raise ValueError("event actor must be a non-empty string")
    if actor not in seat_policy.seats:
        raise ValueError(f"event actor is not in the configured seat policy: {actor!r}")

    effective_now = now or utc_now()
    root_path = Path(root).expanduser()
    backup_path = Path(backup_root).expanduser()
    paths = _lane_paths(root_path, backup_path, actor)
    _require_file(paths["lane"], "canonical lane")

    backup_errors: list[str] = []
    failing_stage: str | None = None
    lane_after = b""
    mirror_after = b""
    anchor_line: bytes | None = None
    receipt_id = ""
    line_sha = ""
    lane_ok = False
    mirror_ok = False

    with ExitStack() as stack:
        stack.enter_context(_locked(paths["lane_lock"]))
        backup_locked = True
        try:
            stack.enter_context(_locked(paths["mirror_lock"]))
            stack.enter_context(_locked(paths["anchor_lock"]))
        except OSError as exc:
            backup_locked = False
            failing_stage = "backup-io"
            backup_errors.append(f"backup write path unavailable: {exc}")

        lane_before = paths["lane"].read_bytes()
        parent_sha = sha256_hex(lane_before)
        candidate = dict(event)
        supplied_parent = candidate.get("lane_parent_sha")
        if supplied_parent is not None and supplied_parent != parent_sha:
            raise ValueError("event lane_parent_sha is stale for the current lane head")
        candidate["lane_parent_sha"] = parent_sha
        errors = validate_event_structural(
            candidate,
            lane_actor=actor,
            now=effective_now,
            seat_policy=seat_policy,
        )
        if errors:
            raise ValueError("; ".join(errors))

        canonical_line = canonical_json_line(candidate)
        line_sha = sha256_hex(canonical_line)
        receipt_id = sha256_hex(parent_sha.encode("ascii") + b":" + canonical_line)

        _, lane_after, lane_ok = _append_exact_line(paths["lane"], canonical_line)
        if not lane_ok:
            failing_stage = "lane-read-back"
            backup_errors.append("canonical lane read-back mismatch after append")

        if lane_ok and backup_locked:
            if not paths["mirror"].is_file():
                failing_stage = "mirror-missing"
                backup_errors.append("mirror lane missing; append was not mirrored")
            else:
                try:
                    mirror_before = paths["mirror"].read_bytes()
                    if mirror_before != lane_before:
                        failing_stage = "mirror-diverged"
                        backup_errors.append("mirror head diverged from lane before append")
                    _, mirror_after, mirror_ok = _append_exact_line(paths["mirror"], canonical_line)
                    if not mirror_ok:
                        failing_stage = "mirror-read-back"
                        backup_errors.append("mirror read-back mismatch after append")
                except OSError as exc:
                    failing_stage = "mirror-append"
                    backup_errors.append(f"mirror append failed: {exc}")

            if mirror_ok:
                if not paths["anchor"].is_file():
                    failing_stage = "anchor-missing"
                    backup_errors.append("digest anchor missing; append was not anchored")
                else:
                    try:
                        anchor_before = paths["anchor"].read_bytes()
                        previous_anchor_sha, chain_errors = _anchor_chain_head(anchor_before, actor)
                        if chain_errors or previous_anchor_sha is None:
                            failing_stage = "anchor-chain"
                            backup_errors.extend(
                                chain_errors or ["anchor chain could not be verified"]
                            )
                        else:
                            anchor_row = {
                                "schema": ANCHOR_SCHEMA,
                                "ts": format_z_timestamp(effective_now),
                                "seat": actor,
                                "lane_sha256": sha256_hex(lane_after),
                                "lane_bytes": len(lane_after),
                                "mirror_sha256": sha256_hex(mirror_after),
                                "mirror_bytes": len(mirror_after),
                                "appended_line_sha256": line_sha,
                                "receipt_id": receipt_id,
                                "previous_anchor_sha256": previous_anchor_sha,
                            }
                            anchor_line = canonical_json_line(anchor_row)
                            _, _anchor_after, anchor_ok = _append_exact_line(
                                paths["anchor"], anchor_line
                            )
                            if not anchor_ok:
                                failing_stage = "anchor-read-back"
                                backup_errors.append("anchor read-back mismatch after append")
                    except OSError as exc:
                        failing_stage = "anchor-append"
                        backup_errors.append(f"anchor append failed: {exc}")

    backup_state = "ok" if lane_ok and not backup_errors else "degraded"
    root_spellings = _spellings(root_path)
    backup_spellings = _spellings(backup_path)
    return {
        "schema": APPEND_RECEIPT_SCHEMA,
        "ts": format_z_timestamp(effective_now),
        "seat": actor,
        "gate_id": candidate.get("id"),
        "event_type": candidate.get("type"),
        "appended": lane_ok,
        "lane_path": str(paths["lane"]),
        "lane_sha256": sha256_hex(lane_after),
        "lane_bytes": len(lane_after),
        "appended_line_sha256": line_sha,
        "mirror_path": str(paths["mirror"]),
        "mirror_sha256": sha256_hex(mirror_after),
        "mirror_bytes": len(mirror_after),
        "anchor_path": str(paths["anchor"]),
        "anchor_row_sha256": sha256_hex(anchor_line) if anchor_line is not None else None,
        "receipt_id": receipt_id,
        "backup_state": backup_state,
        "failing_stage": failing_stage,
        "backup_errors": backup_errors,
        "root": root_spellings["canonical"],
        "root_input": root_spellings["input"],
        "backup_root": backup_spellings["canonical"],
        "backup_input": backup_spellings["input"],
    }


def verify_backup(
    root: str | Path,
    backup_root: str | Path,
    *,
    seat_policy: SeatPolicy = DEFAULT_SEAT_POLICY,
) -> dict[str, Any]:
    """Compare lane, mirror, and anchor heads as operational backup health."""
    root_path = Path(root).expanduser()
    backup_path = Path(backup_root).expanduser()
    seats: dict[str, Any] = {}
    all_errors: list[str] = []
    for seat in sorted(seat_policy.seats):
        paths = _lane_paths(root_path, backup_path, seat)
        errors: list[str] = []
        lane_data = b""
        mirror_data = b""
        anchor_data = b""
        for key, label in (
            ("lane", "canonical lane"),
            ("mirror", "mirror lane"),
            ("anchor", "digest anchor"),
        ):
            if not paths[key].is_file():
                errors.append(f"{label} missing: {paths[key]}")
        if not errors:
            lane_data = paths["lane"].read_bytes()
            mirror_data = paths["mirror"].read_bytes()
            anchor_data = paths["anchor"].read_bytes()
            if lane_data != mirror_data:
                errors.append("lane/mirror head mismatch")
            rows, anchor_errors = _parse_anchor_rows(anchor_data, seat)
            errors.extend(anchor_errors)
            if not rows and lane_data:
                errors.append("non-empty lane has no digest anchor rows")
            if rows:
                latest = rows[-1]
                if latest.get("lane_sha256") != sha256_hex(lane_data):
                    errors.append("latest anchor lane sha256 does not match lane head")
                if latest.get("lane_bytes") != len(lane_data):
                    errors.append("latest anchor lane byte length does not match lane head")
                if latest.get("mirror_sha256") != sha256_hex(mirror_data):
                    errors.append("latest anchor mirror sha256 does not match mirror head")
                if latest.get("mirror_bytes") != len(mirror_data):
                    errors.append("latest anchor mirror byte length does not match mirror head")
        state = "degraded" if errors else "ok"
        seats[seat] = {
            "backup_state": state,
            "lane_sha256": sha256_hex(lane_data),
            "lane_bytes": len(lane_data),
            "mirror_sha256": sha256_hex(mirror_data),
            "mirror_bytes": len(mirror_data),
            "errors": errors,
        }
        all_errors.extend(f"{seat}: {error}" for error in errors)
    return {
        "schema": BACKUP_REPORT_SCHEMA,
        "generated_at": format_z_timestamp(utc_now()),
        "root": str(root_path),
        "backup_root": str(backup_path),
        "backup_state": "degraded" if all_errors else "ok",
        "seats": seats,
        "errors": all_errors,
        "note": "operational backup health only; not gate satisfaction semantics",
    }
