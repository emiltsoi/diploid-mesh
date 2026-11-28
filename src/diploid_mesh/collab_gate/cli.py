"""Command-line surface for collab-gate lane tooling."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from diploid_mesh.collab_gate.canon import artifact_binding_errors, compute_digest
from diploid_mesh.collab_gate.fold import evaluate_gate, lint_lanes
from diploid_mesh.collab_gate.lane import (
    SurfaceError,
    append_event,
    init_surface,
    seat_policy_from_seats,
    verify_backup,
)
from diploid_mesh.collab_gate.schema import DEFAULT_SEAT_POLICY, parse_z_timestamp, utc_now

ROOT_ENV = "COLLAB_GATE_ROOT"
BACKUP_ROOT_ENV = "COLLAB_GATE_BACKUP_ROOT"
SEATS_ENV = "COLLAB_GATE_SEATS"
OPERATOR_SEAT_ENV = "COLLAB_GATE_OPERATOR_SEAT"


def _print_json(value: dict[str, Any]) -> None:
    print(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2))


def _print_error(message: str) -> None:
    print(f"collab-gate: error: {message}", file=sys.stderr)


def _configured_root(value: str | None, env_name: str, label: str) -> str:
    configured = value or os.environ.get(env_name)
    if not configured:
        raise ValueError(f"{label} is required (option or {env_name})")
    return configured


def _seat_policy_from_args(args: argparse.Namespace):
    seats_value = getattr(args, "seats", None) or os.environ.get(SEATS_ENV)
    operator_seat = (
        getattr(args, "operator_seat", None) or os.environ.get(OPERATOR_SEAT_ENV) or "operator"
    )
    if not seats_value:
        if operator_seat != DEFAULT_SEAT_POLICY.operator_seat:
            return seat_policy_from_seats(
                sorted(DEFAULT_SEAT_POLICY.peer_seats), operator_seat=operator_seat
            )
        return DEFAULT_SEAT_POLICY
    seats = [item.strip() for item in seats_value.split(",") if item.strip()]
    return seat_policy_from_seats(seats, operator_seat=operator_seat)


def _load_json_value(args: argparse.Namespace, json_arg: str, file_arg: str, label: str) -> Any:
    inline = getattr(args, json_arg, None)
    file_value = getattr(args, file_arg, None)
    if inline is not None and file_value is not None:
        raise ValueError(
            f"use only one of --{json_arg.replace('_', '-')} or --{file_arg.replace('_', '-')}"
        )
    if inline is not None:
        return json.loads(inline)
    if file_value is not None:
        return json.loads(Path(file_value).read_text(encoding="utf-8"))
    raise ValueError(f"{label} JSON is required")


def _parse_now(value: str | None) -> datetime:
    if value is None:
        return utc_now()
    parsed = parse_z_timestamp(value)
    if parsed is None:
        raise ValueError("--now must be a UTC ISO-8601 timestamp ending in Z")
    return parsed


def _add_surface_args(parser: argparse.ArgumentParser, *, backup: bool = True) -> None:
    parser.add_argument("--root", help=f"canonical gate root (or {ROOT_ENV})")
    if backup:
        parser.add_argument("--backup-root", help=f"backup root (or {BACKUP_ROOT_ENV})")
    parser.add_argument("--seats", help=f"comma-separated seat names (or {SEATS_ENV})")
    parser.add_argument("--operator-seat", help=f"operator seat name (or {OPERATOR_SEAT_ENV})")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m diploid_mesh.collab_gate.cli")
    subparsers = parser.add_subparsers(dest="command", required=True)

    init_parser = subparsers.add_parser("init", help="initialize lane and backup surfaces")
    _add_surface_args(init_parser)

    append_parser = subparsers.add_parser("append", help="append one canonical event")
    _add_surface_args(append_parser)
    append_parser.add_argument("--event-json", help="event as a JSON string")
    append_parser.add_argument("--event-file", help="path to a JSON event file")
    append_parser.add_argument("--now", help="validation time as a UTC Z timestamp")

    lint_parser = subparsers.add_parser("lint", help="lint lane evidence without satisfaction")
    _add_surface_args(lint_parser)
    lint_parser.add_argument("--gate-id", help="optional gate id to select")
    lint_parser.add_argument("--now", help="lint time as a UTC Z timestamp")

    evaluate_parser = subparsers.add_parser(
        "evaluate", help="evaluate one exact binding/transition"
    )
    _add_surface_args(evaluate_parser)
    evaluate_parser.add_argument("--gate-id", required=True)
    evaluate_parser.add_argument("--transition", required=True)
    evaluate_parser.add_argument("--artifact-binding-json")
    evaluate_parser.add_argument("--artifact-binding-file")
    evaluate_parser.add_argument("--now", help="evaluation time as a UTC Z timestamp")

    backup_parser = subparsers.add_parser("backup-check", help="verify lane/mirror/anchor heads")
    _add_surface_args(backup_parser)

    bind_file_parser = subparsers.add_parser(
        "bind-file", help="print a canonical file-digest binding"
    )
    bind_file_parser.add_argument("--path", required=True, help="file to digest and canonicalize")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        seat_policy = _seat_policy_from_args(args)
        if args.command == "bind-file":
            input_path = Path(args.path).expanduser()
            canonical_path = os.path.realpath(input_path)
            digest = compute_digest(canonical_path, "sha256-file-bytes")
            binding = {"kind": "file-digest", "path": canonical_path, "sha256": digest}
            errors = artifact_binding_errors(binding, check_file_realpath=True)
            if errors:
                raise ValueError("; ".join(errors))
            _print_json(
                {
                    "input_path": str(input_path),
                    "canonical_path": canonical_path,
                    "sha256": digest,
                    "artifact_binding": binding,
                }
            )
            return 0

        root = _configured_root(args.root, ROOT_ENV, "gate root")
        backup_root = (
            _configured_root(args.backup_root, BACKUP_ROOT_ENV, "backup root")
            if hasattr(args, "backup_root")
            else None
        )

        if args.command == "init":
            _print_json(init_surface(root, backup_root, seat_policy=seat_policy))
            return 0

        if args.command == "append":
            event = _load_json_value(args, "event_json", "event_file", "event")
            receipt = append_event(
                root,
                backup_root,
                event,
                seat_policy=seat_policy,
                now=_parse_now(args.now),
            )
            _print_json(receipt)
            if not receipt["appended"]:
                return 2
            return 0 if receipt["backup_state"] == "ok" else 1

        if args.command == "lint":
            report = lint_lanes(
                root,
                gate_id=args.gate_id,
                now=_parse_now(args.now),
                seat_policy=seat_policy,
            )
            backup_report = verify_backup(root, backup_root, seat_policy=seat_policy)
            report["backup"] = backup_report
            _print_json(report)
            if report["lane_health"] != "ok" or backup_report["backup_state"] != "ok":
                return 1
            return 0

        if args.command == "evaluate":
            binding = _load_json_value(
                args,
                "artifact_binding_json",
                "artifact_binding_file",
                "artifact binding",
            )
            report = evaluate_gate(
                root,
                args.gate_id,
                binding,
                args.transition,
                now=_parse_now(args.now),
                seat_policy=seat_policy,
            )
            report["backup"] = verify_backup(root, backup_root, seat_policy=seat_policy)
            _print_json(report)
            return 0

        if args.command == "backup-check":
            report = verify_backup(root, backup_root, seat_policy=seat_policy)
            _print_json(report)
            return 0 if report["backup_state"] == "ok" else 1
    except (TypeError, ValueError, SurfaceError, OSError, json.JSONDecodeError) as exc:
        _print_error(str(exc))
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
