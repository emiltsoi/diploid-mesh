"""receipt/1 — mesh delivery receipts (SPEC rev6 Part A).

The store, query verifier/answer builder, rate limiter, and send-side
predecessor-query helpers. Single writer library: the harness process
writes rows (ingress + turn lifecycle); the MCP subprocess only ever
*queries* peer endpoints — it never opens this store.
"""

from __future__ import annotations

import fcntl
import json
import logging
import threading
import time
from collections import defaultdict, deque
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse, urlunparse

from mesh_core.crypto import sign_message, verify_message

logger = logging.getLogger(__name__)

PROTOCOL = "receipt/1"

# standing/1 (WO-20261221-5, SPEC §A5 surface 2): the advert rides every dict
# answer to the `latest` query — the surface a sender already reads on every
# send. A sender adds about/claim/finding only when it sees this value (§A6).
STANDING = "standing/1"

# Row states (A3) and kinds (A2).
DELIVERED = "delivered"
TURN_STARTED = "turn_started"
TURN_COMPLETED = "turn_completed"
TURN_ABORTED = "turn_aborted"
ROW_STATES = {DELIVERED, TURN_STARTED, TURN_COMPLETED, TURN_ABORTED}
KIND_MESSAGE = "message"
KIND_DSN = "dsn"

_ALLOWED_BODY_KEYS = {"message_id", "latest", "target_agent"}
_MAX_BYTES = 16 * 1024 * 1024
_GENERATIONS = 3
_TS_WINDOW_S = 300.0
_RATE_WINDOW_S = 60.0


def _now_iso() -> str:
    """ISO-8601 with offset and milliseconds (A2)."""
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def _parse_iso(at: str | None) -> float | None:
    if not at:
        return None
    try:
        return datetime.fromisoformat(at).timestamp()
    except ValueError:
        return None


class ReceiptStoreCorrupt(Exception):
    """A torn/corrupt JSONL line anywhere in the fold => ``unknown`` (V19)."""


class ReceiptStore:
    """Append-only per-peer receipt store (A2).

    - ``<root>/<agent>.jsonl`` — the live file; ``<agent>.N.jsonl`` retained
      generations (``.1`` newest … ``.3`` oldest), rotated at 16 MiB.
    - ``<agent>.lock`` — dedicated, never rotated (flock for cross-process
      append safety + in-process threading.Lock for reads/writes).
    - ``<agent>.write-failures.json`` — durable ``{count, last_at}`` marker
      (A5.2). ``write_failures`` = max(durable, in-memory);
      ``last_failure_at`` = later of the two. ``failure_seq`` is a monotonic
      in-process sequence — the failure-window gate keys off it so a
      ``clear_failures`` mid-attempt cannot reopen speculation.
    """

    def __init__(self, root: Path, agent_name: str) -> None:
        self.root = Path(root)
        self.agent_name = agent_name
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock_path = self.root / f"{agent_name}.lock"
        self._live = self.root / f"{agent_name}.jsonl"
        self._marker = self.root / f"{agent_name}.write-failures.json"
        self._mutex = threading.Lock()
        self._mem_failures = 0
        self._mem_last_failure_at: str | None = None
        self._failure_seq = 0

    # -- failure accounting -------------------------------------------------

    @property
    def failure_seq(self) -> int:
        """Monotonic in-process write-failure sequence (never reset)."""
        return self._failure_seq

    def _durable_marker(self) -> tuple[int, str | None]:
        try:
            data = json.loads(self._marker.read_text())
            return int(data.get("count", 0)), data.get("last_at")
        except Exception:  # noqa: BLE001 — any unreadable marker counts as none
            return 0, None

    @property
    def write_failures(self) -> int:
        durable_count, _ = self._durable_marker()
        return max(durable_count, self._mem_failures)

    @property
    def last_failure_at(self) -> str | None:
        _, durable_at = self._durable_marker()
        mem_at = self._mem_last_failure_at
        if durable_at and mem_at:
            return max(durable_at, mem_at)
        return durable_at or mem_at

    def _record_failure(self) -> None:
        """Count a write failure: in-memory floor + seq, then durable marker.

        A failed marker write is the spec's named residual — the in-memory
        value stands for the life of the process (A5.2).
        """
        self._mem_failures += 1
        self._mem_last_failure_at = _now_iso()
        self._failure_seq += 1
        try:
            durable_count, _ = self._durable_marker()
            self._marker.write_text(
                json.dumps(
                    {
                        "count": max(durable_count, self._mem_failures),
                        "last_at": self._mem_last_failure_at,
                    }
                )
            )
        except OSError:
            logger.exception("[receipt] could not write durable failure marker")

    def clear_failures(self) -> tuple[bool, str | None]:
        """Unlink the durable marker first (error on OSError), then zero in-memory.

        ``failure_seq`` is deliberately NOT reset — it is a gate signal, not
        a health counter.
        """
        try:
            self._marker.unlink(missing_ok=True)
        except OSError as exc:
            return False, str(exc)
        self._mem_failures = 0
        self._mem_last_failure_at = None
        return True, None

    # -- writes --------------------------------------------------------------

    def _files_oldest_first(self) -> list[Path]:
        gens = [self.root / f"{self.agent_name}.{n}.jsonl" for n in range(_GENERATIONS, 0, -1)]
        return [p for p in gens if p.exists()] + [self._live]

    def _rotate_locked(self) -> None:
        for n in range(_GENERATIONS, 1, -1):
            src = self.root / f"{self.agent_name}.{n - 1}.jsonl"
            dst = self.root / f"{self.agent_name}.{n}.jsonl"
            if src.exists():
                src.replace(dst)
        if self._live.exists():
            self._live.replace(self.root / f"{self.agent_name}.1.jsonl")

    def append(self, row: dict) -> bool:
        """Append one row; return True iff it is durable.

        Never raises — a receipt write must never alter or crash a turn.
        OSError => counted (durable marker attempted + in-memory floor) and
        ``failure_seq`` advanced.
        """
        try:
            self._live.parent.mkdir(parents=True, exist_ok=True)
            if self._live.exists() and self._live.stat().st_size > _MAX_BYTES:
                self._rotate_locked()
            with self._lock_path.open("a+b") as lockf:
                fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
                try:
                    with self._live.open("a", encoding="utf-8") as f:
                        f.write(json.dumps(row, separators=(",", ":")) + "\n")
                        f.flush()
                finally:
                    fcntl.flock(lockf.fileno(), fcntl.LOCK_UN)
            return True
        except OSError:
            logger.exception("[receipt] append failed: %s", row.get("message_id"))
            self._record_failure()
            return False

    # -- reads (append order is truth — never sort by `at`) -------------------

    def iter_rows(self) -> Iterator[dict]:
        """Yield rows oldest-retained-generation → live, line order within."""
        for path in self._files_oldest_first():
            if not path.exists():
                continue
            try:
                with path.open("r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            row = json.loads(line)
                        except json.JSONDecodeError as exc:
                            raise ReceiptStoreCorrupt(str(path)) from exc
                        if not isinstance(row, dict):
                            raise ReceiptStoreCorrupt(str(path))
                        yield row
            except OSError as exc:
                raise ReceiptStoreCorrupt(str(path)) from exc

    def rows_for(self, message_id: str) -> list[dict]:
        return [r for r in self.iter_rows() if r.get("message_id") == message_id]

    def latest_for(self, message_id: str) -> dict | None:
        rows = self.rows_for(message_id)
        return rows[-1] if rows else None

    def latest_rows(self) -> dict[str, dict]:
        """message_id -> its last row in append order."""
        out: dict[str, dict] = {}
        for row in self.iter_rows():
            mid = row.get("message_id")
            if mid:
                out[mid] = row
        return out

    def delivered_row_for(self, message_id: str) -> dict | None:
        for row in self.iter_rows():
            if row.get("message_id") == message_id and row.get("state") == DELIVERED:
                return row
        return None

    def latest_delivered(self, sender: str) -> dict | None:
        """Most recent ``delivered`` row by ``sender``, DSNs excluded (A4/C-8)."""
        found = None
        for row in self.iter_rows():
            if (
                row.get("state") == DELIVERED
                and row.get("sender") == sender
                and row.get("kind") != KIND_DSN
            ):
                found = row
        return found

    def sessions_for(self, message_id: str) -> list[str]:
        """Distinct non-null sessions, first-appearance order (A6.4)."""
        seen: list[str] = []
        for row in self.rows_for(message_id):
            sess = row.get("session")
            if sess and sess not in seen:
                seen.append(sess)
        return seen

    def activity(self) -> dict:
        """Seat-level activity (WO-20261224-20, SPEC §A1): what this seat is ON.

        Append order is truth — never ``at`` (receipt/1). A message whose LAST
        row has ``kind == "dsn"`` is a notification, not an inbound message —
        skipped entirely (parity with hermes-mesh 0.1.36 ``activity()``).

          active         — ``turn_started`` beats ``delivered``: if any
                           message's last row is turn_started, the newest of
                           those by append order; only when none exists, the
                           newest message whose last row is delivered.
                           {message_id, from, state, at} or None (measured
                           idle). A later-delivered queue item never displaces
                           the message the turn is executing.
          last_completed — the newest message whose last row is
                           turn_completed (turn_aborted is NOT completed):
                           {message_id, from, at} or None.

        A crashed turn keeps ``active`` set — ``at`` is the staleness read,
        never liveness.
        """
        last: dict[str, tuple[int, dict]] = {}
        for pos, row in enumerate(self.iter_rows()):
            mid = row.get("message_id")
            if isinstance(mid, str) and mid:
                last[mid] = (pos, row)

        active_ts = None
        active_ts_pos = -1
        active_del = None
        active_del_pos = -1
        completed = None
        completed_pos = -1
        for mid, (pos, row) in last.items():
            if row.get("kind") == KIND_DSN:
                continue
            state = row.get("state")
            if state == TURN_STARTED and pos > active_ts_pos:
                active_ts_pos = pos
                active_ts = {
                    "message_id": mid,
                    "from": row.get("sender"),
                    "state": state,
                    "at": row.get("at"),
                }
            elif state == DELIVERED and pos > active_del_pos:
                active_del_pos = pos
                active_del = {
                    "message_id": mid,
                    "from": row.get("sender"),
                    "state": state,
                    "at": row.get("at"),
                }
            elif state == TURN_COMPLETED and pos > completed_pos:
                completed_pos = pos
                completed = {
                    "message_id": mid,
                    "from": row.get("sender"),
                    "at": row.get("at"),
                }
        active = active_ts if active_ts is not None else active_del
        return {"active": active, "last_completed": completed}


_store_registry: dict[tuple[str, str], ReceiptStore] = {}
_store_registry_lock = threading.Lock()


def get_store(root: Path, agent_name: str) -> ReceiptStore:
    """Process-wide store handle — one seat, one store, one process."""
    key = (str(Path(root).resolve()), agent_name)
    with _store_registry_lock:
        store = _store_registry.get(key)
        if store is None:
            store = ReceiptStore(Path(root), agent_name)
            _store_registry[key] = store
        return store


def reset_store_cache() -> None:
    """Test seam: drop cached stores so tmp-path fixtures isolate cleanly."""
    with _store_registry_lock:
        _store_registry.clear()


# -- row helpers -------------------------------------------------------------


def make_row(
    *,
    message_id: str,
    target_agent: str,
    state: str,
    sender: str,
    reply: str,
    session: str | None = None,
    ref: str | None = None,
    kind: str = KIND_MESSAGE,
) -> dict:
    return {
        "message_id": message_id,
        "target_agent": target_agent,
        "session": session,
        "state": state,
        "at": _now_iso(),
        "sender": sender,
        "ref": ref,
        "reply": reply,
        "kind": kind,
    }


def mesh_message_metas(payload: dict, reason: str | None) -> list[dict]:
    """Envelope dicts carried by a mesh wake payload (digest fans out, C-5).

    Each returned dict is the ``mesh_payload`` built at ingress: it carries
    ``message_id``, ``sender``, ``reply``, ``ref``.
    """
    if reason == "mesh_digest":
        return [
            item["mesh"]
            for item in payload.get("messages") or []
            if isinstance(item, dict) and isinstance(item.get("mesh"), dict)
        ]
    if reason == "mesh":
        mesh = payload.get("mesh")
        return [mesh] if isinstance(mesh, dict) else []
    return []


# -- endpoint: verification + answer building --------------------------------


class ReceiptHTTPError(Exception):
    def __init__(self, status: int, reason: str) -> None:
        self.status = status
        self.reason = reason
        super().__init__(reason)


class ReceiptRateLimiter:
    """Sliding-window per-asker limiter, charged after verification (A6.3)."""

    def __init__(self, per_minute: int = 60) -> None:
        self.per_minute = per_minute
        self._hits: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, asker: str, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        with self._lock:
            hits = self._hits[asker]
            while hits and hits[0] <= now - _RATE_WINDOW_S:
                hits.popleft()
            if len(hits) >= self.per_minute:
                return False
            hits.append(now)
            return True


def verify_receipt_query(*, sender_public_key_for, headers: dict[str, str], body: bytes) -> str:
    """Verify a POST /mesh/receipt request; return the authenticated asker.

    ``sender_public_key_for`` resolves an asker name to a public key (the
    ``DiploidMesh._sender_public_key`` callable). Raises ReceiptHTTPError(401).
    """
    asker = headers.get("x-mesh-from", "")
    timestamp = headers.get("x-mesh-timestamp", "")
    signature = headers.get("x-mesh-signature", "")
    if not asker or not timestamp or not signature:
        raise ReceiptHTTPError(401, "missing X-Mesh-From/Timestamp/Signature")
    if "\n" in asker or "\n" in timestamp:
        raise ReceiptHTTPError(401, "asker/timestamp must not contain newline")
    try:
        ts = float(timestamp)
    except ValueError as exc:
        raise ReceiptHTTPError(401, "invalid X-Mesh-Timestamp") from exc
    if abs(time.time() - ts) > _TS_WINDOW_S:
        raise ReceiptHTTPError(401, "timestamp outside ±300s window")
    public_key = sender_public_key_for(asker)
    if not public_key:
        raise ReceiptHTTPError(401, f"unknown asker {asker}")
    signed = f"{timestamp}\nPOST\n/mesh/receipt\n{asker}\n".encode() + body
    if not verify_message(public_key, signed, signature):
        raise ReceiptHTTPError(401, "signature verification failed")
    return asker


def validate_receipt_body(*, body: bytes, local_agent: str) -> dict:
    """Strict body validation (A6.1/A6.3): exactly the two shapes, nothing else."""
    try:
        payload = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise ReceiptHTTPError(400, "invalid JSON body") from exc
    if not isinstance(payload, dict):
        raise ReceiptHTTPError(400, "body must be a JSON object")
    unknown = set(payload) - _ALLOWED_BODY_KEYS
    if unknown:
        raise ReceiptHTTPError(400, f"unknown key(s): {sorted(unknown)}")
    target = payload.get("target_agent")
    if not isinstance(target, str) or not target or target != local_agent:
        raise ReceiptHTTPError(400, "missing or unknown target_agent")
    has_mid = "message_id" in payload
    has_latest = "latest" in payload
    if has_mid == has_latest:
        raise ReceiptHTTPError(400, "exactly one of message_id / latest")
    if has_latest and payload["latest"] is not True:
        raise ReceiptHTTPError(400, "latest must be boolean true")
    if has_mid and not isinstance(payload["message_id"], str):
        raise ReceiptHTTPError(400, "message_id must be a string")
    return payload


def _base_answer(target_agent: str, failures: int, message_id: str | None) -> dict:
    return {
        "message_id": message_id,
        "target_agent": target_agent,
        "answer": None,
        "receipt_write_failures": failures,
        "protocol": PROTOCOL,
    }


def _state_answer(
    *, store: ReceiptStore, message_id: str, latest: dict, delivered_at: str | None, base: dict
) -> dict:
    sessions = store.sessions_for(message_id)
    age_s = 0
    if delivered_at:
        ts = _parse_iso(delivered_at)
        if ts is not None:
            age_s = max(0, int(time.time() - ts))
    base.update(
        {
            "answer": "state",
            "state": latest.get("state"),
            "session": latest.get("session"),
            "sessions": sessions,
            "ambiguous": len(sessions) >= 2,
            "at": latest.get("at"),
            "age_s": age_s,
            "reply": latest.get("reply"),
        }
    )
    return base


def answer_receipt_query(
    *, store: ReceiptStore, asker: str, payload: dict, local_agent: str
) -> dict:
    """Build the 200 answer per §A6.4.

    Ordering (R3/Linda): unknown-classification BEFORE entitlement —
    a corrupt store or an unconfirmed answer under write failures returns
    ``unknown`` regardless of the sender==asker check (A6.5 residual).
    """
    failures = store.write_failures
    last_failure_at = store.last_failure_at
    last_failure_ts = _parse_iso(last_failure_at)

    def unconfirmed(row_at: str | None) -> bool:
        """A row confirms only if written after the last failure (A5.1)."""
        if failures == 0:
            return False
        if last_failure_ts is None:
            # failures counted but no timestamp — treat everything unconfirmed
            return True
        row_ts = _parse_iso(row_at)
        return row_ts is None or row_ts <= last_failure_ts

    def unknown_answer(message_id: str | None) -> dict:
        ans = _base_answer(local_agent, failures, message_id)
        ans["answer"] = "unknown"
        return ans

    try:
        if "latest" in payload:
            selected = store.latest_delivered(asker)
            if selected is None:
                ans = _base_answer(local_agent, failures, None)
                ans["answer"] = "unknown" if failures > 0 else "absent"
            else:
                mid = selected["message_id"]
                rows = store.rows_for(mid)
                latest = rows[-1]
                delivered = store.delivered_row_for(mid)
                # latest query: confirmed iff the DELIVERED row post-dates the
                # last failure (A5.1), not the latest row.
                if failures > 0 and unconfirmed((delivered or {}).get("at")):
                    ans = unknown_answer(mid)
                else:
                    ans = _state_answer(
                        store=store,
                        message_id=mid,
                        latest=latest,
                        delivered_at=(delivered or {}).get("at"),
                        base=_base_answer(local_agent, failures, mid),
                    )
            # seat-activity (WO-20261224-20, SPEC §A3/A4): the per-SEAT slice
            # rides every dict latest answer whose store can prove itself —
            # state AND absent alike; ABSENT (never null) on unknown, where
            # nothing is measured.
            if ans.get("answer") != "unknown":
                seat_activity = store.activity()
                ans["active"] = seat_activity["active"]
                ans["last_completed"] = seat_activity["last_completed"]
            ans["standing"] = STANDING
            return ans

        mid = payload["message_id"]
        rows = store.rows_for(mid)
        if not rows:
            ans = _base_answer(local_agent, failures, mid)
            ans["answer"] = "unknown" if failures > 0 else "absent"
            return ans
        latest = rows[-1]
        # message_id query: confirmed iff the message's latest row post-dates
        # the last failure (A5.1) — evaluated before entitlement (A6.5).
        if failures > 0 and unconfirmed(latest.get("at")):
            return unknown_answer(mid)
        # entitlement: the asker must be the receipt's sender (403 otherwise)
        if latest.get("sender") != asker:
            raise ReceiptHTTPError(403, "asker is not the sender on that receipt")
        return _state_answer(
            store=store,
            message_id=mid,
            latest=latest,
            delivered_at=(store.delivered_row_for(mid) or {}).get("at"),
            base=_base_answer(local_agent, failures, mid),
        )
    except ReceiptStoreCorrupt:
        ans = unknown_answer(payload.get("message_id"))
        if "latest" in payload:
            ans["standing"] = STANDING
        return ans


def handle_receipt_query(
    *,
    mesh,
    store: ReceiptStore,
    limiter: ReceiptRateLimiter,
    headers: dict[str, str],
    body: bytes,
    local_agent: str,
) -> tuple[int, dict]:
    """POST /mesh/receipt pipeline: 401 → 429 → 400 → unknown/403 → answer."""
    asker = verify_receipt_query(
        sender_public_key_for=mesh._sender_public_key, headers=headers, body=body
    )
    if not limiter.allow(asker):
        raise ReceiptHTTPError(429, "rate limited")
    payload = validate_receipt_body(body=body, local_agent=local_agent)
    return 200, answer_receipt_query(
        store=store, asker=asker, payload=payload, local_agent=local_agent
    )


# -- send side: predecessor query + block ------------------------------------


def receipt_url_for(webhook_url: str) -> str:
    """Peer webhook URL with its final path segment replaced by ``receipt`` (A6.2)."""
    parsed = urlparse(webhook_url)
    path = parsed.path or ""
    if path in ("", "/"):
        path = "/mesh/receipt"
    else:
        segs = path.rsplit("/", 1)
        path = segs[0] + "/receipt"
    return urlunparse(parsed._replace(path=path))


def build_receipt_query(
    *, private_key_pem: str, asker: str, target_agent: str
) -> tuple[bytes, dict[str, str]]:
    """Signed ``{"latest": true, "target_agent": <peer>}`` request (A6.1).

    Signs the EXACT bytes sent; header strings verbatim, no reformat.
    """
    body = json.dumps(
        {"latest": True, "target_agent": target_agent}, separators=(",", ":")
    ).encode()
    timestamp = str(time.time())
    signing_input = f"{timestamp}\nPOST\n/mesh/receipt\n{asker}\n".encode() + body
    headers = {
        "Content-Type": "application/json",
        "X-Mesh-From": asker,
        "X-Mesh-Timestamp": timestamp,
        "X-Mesh-Signature": sign_message(private_key_pem, signing_input),
    }
    return body, headers


def predecessor_echo(answer: dict | None, *, target_agent: str) -> dict:
    """The ``predecessor`` object carried on an allowed send (A7/V20).

    ``None`` (unknown) => nulls + ``ambiguous: false``; ``target_agent``
    always carries the peer name.
    """
    echo = {
        "message_id": None,
        "target_agent": target_agent,
        "session": None,
        "state": None,
        "age_s": None,
        "ambiguous": False,
    }
    if answer and answer.get("answer") == "state":
        echo.update(
            {
                "message_id": answer.get("message_id"),
                "session": answer.get("session"),
                "state": answer.get("state"),
                "age_s": answer.get("age_s"),
                "ambiguous": bool(answer.get("ambiguous")),
            }
        )
    return echo


def should_block(
    *, reply: str, action: str, ref: str | None, predecessor: dict | None, max_age_s: float
) -> dict | None:
    """Evaluate the block (A8); return the predecessor state dict when blocking.

    Genuine terminator (rev6): ``reply=end`` AND ``action=info`` AND ``ref``
    — diploid has no constructible outbound thread carrier, so the spec's
    ``(ref or thread set)`` collapses to ``ref``.
    """
    if reply == "end" and action == "info" and ref:
        return None
    if not predecessor or predecessor.get("answer") != "state":
        return None
    if predecessor.get("reply") != "yes":
        return None
    if predecessor.get("state") not in (DELIVERED, TURN_STARTED):
        return None
    age_s = predecessor.get("age_s")
    if age_s is None or float(age_s) >= max_age_s:
        return None
    return predecessor
