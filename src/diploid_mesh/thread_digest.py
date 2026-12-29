"""Closed-thread digest ledger — durable per-chat summaries of ended threads.

WO-20261221-3: when a thread ends (``reply=end`` / THREAD_CLOSED terminator),
record a durable summary on the receiving end — parties, topic,
verdict-or-decision, ref chain/msg ids — so the conversation outcome
survives sleep. One append-only JSONL line per terminated thread, a sibling
of ``chat_mesh_history.jsonl`` in the receiving chat directory.

The digest is derived evidence: the full bodies already live in the history
journal, so each record carries capped excerpts plus the complete msg_id/ref
chain needed to resolve the thread again. A digest write must never reject
or delay delivered traffic — callers wrap the record function best-effort.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from mesh_core.envelope import MeshEnvelope

from diploid_mesh._paths import safe_dir_name
from diploid_mesh.open_threads import _lock_fd_windows, _unlock_fd_windows
from diploid_mesh.thread_read import resolve_thread

try:
    import fcntl
except ImportError:  # pragma: no cover - POSIX-only feature
    fcntl = None  # type: ignore[assignment]

try:
    import msvcrt
except ImportError:  # pragma: no cover - Windows-only feature
    msvcrt = None  # type: ignore[assignment]

DIGEST_FILENAME = "chat_mesh_thread_digests.jsonl"
SCHEMA_VERSION = 1
TOPIC_BODY_CAP = 600
TERMINAL_BODY_CAP = 2000


def digest_path(sessions_root: str | Path, chat_id: str) -> Path:
    return Path(sessions_root) / safe_dir_name(chat_id) / DIGEST_FILENAME


def _cap_body(body: str, cap: int) -> dict[str, Any]:
    return {
        "body": body[:cap],
        "body_chars": len(body),
        "truncated": len(body) > cap,
    }


def _append_line(path: Path, record: dict[str, Any]) -> None:
    """Append one fsynced line under the same lock/permissions discipline as
    the history journal."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    line = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        elif msvcrt is not None:
            _lock_fd_windows(fd)
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            path.chmod(0o600)
            lock_path.chmod(0o600)
        except OSError:
            pass
    finally:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        elif msvcrt is not None:
            try:
                _unlock_fd_windows(fd)
            except OSError:
                pass
        os.close(fd)


def read_digests(sessions_root: str | Path, chat_id: str) -> list[dict[str, Any]]:
    path = digest_path(sessions_root, chat_id)
    if not path.exists():
        return []
    records: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return records


def record_closed_thread_digest(
    envelope: MeshEnvelope,
    sessions_root: str | Path,
    chat_id: str,
) -> dict[str, Any] | None:
    """Record one durable digest for a thread terminated by ``envelope``.

    Called on the receiving end after the terminator's history event has
    been journaled, so the component already contains the closing message.
    Idempotent on ``terminator_msg_id``: a retried or replayed terminator
    never writes a second record. Returns the record written, or ``None``
    when the envelope is not a terminator or the thread was already digested.
    """
    if envelope.reply != "end":
        return None

    for existing in read_digests(sessions_root, chat_id):
        if existing.get("terminator_msg_id") == envelope.msg_id:
            return None

    key = envelope.ref or envelope.msg_id
    component = resolve_thread(sessions_root, key)
    events = [e for e in component["events"] if isinstance(e, dict)]

    parties: set[str] = {envelope.sender, envelope.recipient} - {""}
    msg_ids: list[str] = []
    refs: list[str] = []
    for event in events:
        for field in ("sender", "recipient"):
            value = event.get(field)
            if isinstance(value, str) and value:
                parties.add(value)
        msg_id = event.get("msg_id")
        if isinstance(msg_id, str) and msg_id:
            msg_ids.append(msg_id)
        ref = event.get("ref")
        if isinstance(ref, str) and ref and ref not in refs:
            refs.append(ref)

    first = events[0] if events else {}
    terminal_event = next(
        (event for event in reversed(events) if event.get("msg_id") == envelope.msg_id),
        {},
    )
    terminal_body = str(terminal_event.get("body") or envelope.body or "")

    record = {
        "schema_version": SCHEMA_VERSION,
        "kind": "thread-closed-digest",
        "recorded_at": time.time(),
        "closed_at": terminal_event.get("event_ts") or time.time(),
        "chat_id": chat_id,
        "closed_by": envelope.sender,
        "recipient": envelope.recipient,
        "terminator_msg_id": envelope.msg_id,
        "terminator_ref": envelope.ref,
        "thread_key": key,
        "parties": sorted(parties),
        "event_count": len(events),
        "msg_ids": msg_ids,
        "refs": refs,
        "component_truncated": bool(component.get("truncated")),
        "journal_entries_scanned": component.get("journal_entries_scanned", 0),
        "topic": {
            "msg_id": first.get("msg_id"),
            "sender": first.get("sender"),
            **_cap_body(str(first.get("body") or ""), TOPIC_BODY_CAP),
        },
        "terminal": {
            "msg_id": terminal_event.get("msg_id") or envelope.msg_id,
            **_cap_body(terminal_body, TERMINAL_BODY_CAP),
        },
    }
    _append_line(digest_path(sessions_root, chat_id), record)
    return record
