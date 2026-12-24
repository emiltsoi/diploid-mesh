"""mesh_status — the FAMILY roster's liveness (read-only probe).

WO-20261224-14 — parity with the hermes-mesh ``mesh_status`` contract
(hermes-mesh v0.1.34 / WO-20261224-12).  ``mesh_list`` is the vault's
registration view; ``mesh_status`` is whether each registered peer's mesh
door actually answers — plus the capability flags heard from the same
answer and this seat's own last receipt state toward that peer.

Contract:

* ``reach`` is an ENUM STRING — ``"online"`` | ``"no_answer"`` |
  ``"unknown"`` (never bool|null):
    - ``online``   — the peer's /mesh/receipt answered a signed
      ``{"latest": true}`` query (receipt/1).  The probe sends no message;
      it is the existing pre-send predecessor-query path.
    - ``no_answer`` — the probe got no answer (timeout / refused /
      unreachable).  An off-host sleeper reads this; a resting state, not
      an alarm.
    - ``unknown``  — we could not ask properly: no receipt path (http-4xx),
      unparseable body, protocol mismatch, signing failure, local error.
      A peer that answers receipt/1 ``answer="unknown"`` (degraded receipt
      store) also reads here — the door answered but could not confirm.
* ``error`` — per-peer short tag (timeout | refused | no-route | reset |
  http-404 | unparseable | protocol | bad-answer | signing-failed | dns |
  transport | internal); ``None`` when online.  ``error_detail`` keeps the
  raw text (trimmed) when it differs from the tag.
* capability flags from the same answer: ``protocol`` (``receipt/1``) and
  ``standing`` (``standing/1`` or null — diploid does not emit standing
  yet, WO-20261221-5).
* ``my_last_state`` / ``my_last_age_s`` / ``my_last_message_id`` — PER-ASKER:
  the latest receipt state for messages THIS seat sent that peer.  Not a
  global busy light; never compare them across peers — they are different
  conversations.
* provenance: ``checked_at`` (when the probe ran), ``ttl_s`` (cache
  lifetime), ``cached`` (true = served from the in-process cache, so up
  to ttl_s old).
* ``my_last_age_s`` origin: ``checked_at`` minus the receipt answer's ``at``
  row timestamp (the peer's last state-transition row), whole seconds.
* one peer's exception never fails the call — a per-peer try/except turns
  it into ``reach=unknown, error=internal``.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

from diploid_mesh import receipts

logger = logging.getLogger(__name__)

TTL_S = 45
_DEFAULT_TIMEOUT_S = 1.5
_MAX_WORKERS = 16
_VALID_ANSWERS = {"state", "absent", "unknown"}

# In-process roster cache: {"expires": epoch, "checked_at": iso, "peers": list}
_CACHE: dict = {"expires": 0.0, "checked_at": None, "peers": None}
_CACHE_LOCK = threading.Lock()


def _fmt_epoch(epoch: float) -> str:
    return datetime.fromtimestamp(epoch).astimezone().isoformat(timespec="seconds")


def _parse_at(value: Any) -> float | None:
    """Epoch seconds for an ISO-8601 ``at`` value, or None."""
    if not isinstance(value, str) or not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    if dt.tzinfo is None:  # no offset — treat as UTC, never a host-local guess
        dt = dt.replace(tzinfo=UTC)
    return dt.timestamp()


def _roster(mesh: Any) -> list[dict]:
    """The family roster from the local vault (name / role / platform / url)."""
    out = []
    for ident in mesh.list_peers():
        out.append(
            {
                "name": getattr(ident, "name", "") or "",
                "role": getattr(ident, "role", "") or "",
                "platform": getattr(ident, "platform", "") or "",
                "url": getattr(ident, "url", "") or "",
                "allow_loopback": bool(getattr(ident, "allow_loopback", False)),
            }
        )
    return out


def _probe_timeout_s(mesh: Any) -> float:
    """The configured receipt query timeout, defaulting like the send path."""
    try:
        receipt_cfg = getattr(mesh.config.config, "receipt", None)
        return float(getattr(receipt_cfg, "query_timeout_s", _DEFAULT_TIMEOUT_S))
    except Exception:  # noqa: BLE001 — probe must never fail on config shape
        return _DEFAULT_TIMEOUT_S


def _probe_peer(mesh: Any, url: str, name: str, allow_loopback: bool, timeout_s: float) -> dict:
    """One signed receipt/1 ``latest`` query — the probe (sends no message).

    Returns the peer's answer dict, or ``{"answer": "unknown", "error": tag}``
    when the probe itself failed — same shape as hermes
    ``receipts.query_peer_receipt``.
    """
    from mesh_core.delivery import _pinned_request, _resolve_target_url

    try:
        body, headers = receipts.build_receipt_query(
            private_key_pem=mesh.private_key,
            asker=mesh.core_config.agent_name,
            target_agent=name,
        )
    except Exception as exc:  # noqa: BLE001
        return {"answer": "unknown", "error": "signing-failed", "error_detail": str(exc)[:200]}
    try:
        resolved_url = receipts.receipt_url_for(url)
        resolved_url, resolved = _resolve_target_url(resolved_url, allow_loopback=allow_loopback)
        data = _pinned_request(resolved_url, body, headers, timeout_s, allow_loopback, resolved)
    except urllib.error.HTTPError as exc:
        return {"answer": "unknown", "error": f"http-{exc.code}"}
    except Exception as exc:  # noqa: BLE001
        return {"answer": "unknown", "error": str(exc)[:200]}
    try:
        answer = json.loads(data.decode("utf-8"))
    except Exception:  # noqa: BLE001
        return {"answer": "unknown", "error": "unparseable"}
    if not isinstance(answer, dict):
        return {"answer": "unknown", "error": "unparseable"}
    if answer.get("protocol") != receipts.PROTOCOL:
        return {"answer": "unknown", "error": "protocol"}
    if answer.get("answer") not in _VALID_ANSWERS:
        return {"answer": "unknown", "error": "bad-answer"}
    return answer


def _classify_error(err: str) -> tuple[str, str]:
    """(reach, tag) for a probe error string."""
    s = (err or "").lower()
    if s.startswith("http-"):
        return "unknown", (err or "").strip()[:40]
    if s in ("signing-failed", "unparseable", "protocol", "bad-answer"):
        return "unknown", s
    if "timed out" in s or "timeout" in s:
        return "no_answer", "timeout"
    if "refused" in s:
        return "no_answer", "refused"
    if "no route to host" in s:
        return "no_answer", "no-route"
    if "reset" in s:
        return "no_answer", "reset"
    if (
        "name or service not known" in s
        or "name resolution" in s
        or "nodename nor servname" in s
        or "getaddrinfo" in s
    ):
        return "unknown", "dns"
    return "unknown", "transport"


def _base_record(ident: dict) -> dict:
    return {
        "name": ident.get("name", ""),
        "role": ident.get("role", ""),
        "platform": ident.get("platform", ""),
        "url": ident.get("url", ""),
        "reach": "unknown",
        "error": None,
        "error_detail": None,
        "protocol": None,
        "standing": None,
        "my_last_state": None,
        "my_last_age_s": None,
        "my_last_message_id": None,
        "probe_ms": None,
    }


def _fold(ident: dict, ans: dict, checked_epoch: float) -> dict:
    """One peer's record from its receipt answer (or probe error)."""
    rec = _base_record(ident)
    if not isinstance(ans, dict):
        rec["error"] = "internal"
        return rec
    answer = ans.get("answer")
    if answer in ("state", "absent"):
        rec["reach"] = "online"
        rec["protocol"] = ans.get("protocol") or None
        rec["standing"] = ans.get("standing") or None
        if answer == "state":
            rec["my_last_state"] = ans.get("state")
            rec["my_last_message_id"] = ans.get("message_id")
            at = _parse_at(ans.get("at"))
            if at is not None:
                rec["my_last_age_s"] = max(0, int(checked_epoch - at))
        return rec
    raw = str(ans.get("error") or "unknown")
    reach, tag = _classify_error(raw)
    rec["reach"] = reach
    rec["error"] = tag
    rec["error_detail"] = raw[:200] if raw != tag else None
    return rec


def _build_fresh(mesh: Any, timeout_s: float) -> tuple[list[dict], str]:
    """Probe the whole roster once. Returns (peers_sorted, checked_at_iso)."""
    checked_epoch = time.time()
    roster = _roster(mesh)
    global_loopback = bool(getattr(getattr(mesh, "core_config", None), "allow_loopback", False))

    def _one(ident: dict) -> dict:
        try:
            allow = global_loopback or ident.get("allow_loopback", False)
            t0 = time.perf_counter()
            ans = _probe_peer(
                mesh, ident.get("url") or "", ident.get("name") or "", allow, timeout_s
            )
            rec = _fold(ident, ans, checked_epoch)
            rec["probe_ms"] = round((time.perf_counter() - t0) * 1000)
            return rec
        except Exception as exc:  # noqa: BLE001 — one peer must never fail the call
            rec = _base_record(ident)
            rec["error"] = "internal"
            rec["error_detail"] = str(exc)[:200]
            return rec

    workers = min(_MAX_WORKERS, max(1, len(roster)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        peers = list(pool.map(_one, roster))
    return sorted(peers, key=lambda p: p["name"]), _fmt_epoch(checked_epoch)


def build_status(mesh: Any, args: dict | None = None, **kwargs) -> dict:
    """mesh_status — the family roster's liveness (see module docstring)."""
    merged = dict(args) if args else {}
    merged.update(kwargs)

    wanted = None
    names = merged.get("names")
    if isinstance(names, (list, tuple)) and names:
        wanted = {str(n) for n in names if str(n)}

    timeout_s = float(merged.get("timeout_s") or _probe_timeout_s(mesh))

    with _CACHE_LOCK:
        now = time.time()
        if _CACHE["peers"] is not None and now < _CACHE["expires"]:
            peers = _CACHE["peers"]
            checked_at = _CACHE["checked_at"]
            cached = True
        else:
            peers, checked_at = _build_fresh(mesh, timeout_s)
            _CACHE.update(
                {"expires": time.time() + TTL_S, "checked_at": checked_at, "peers": peers}
            )
            cached = False

    if wanted is not None:
        peers = [p for p in peers if p.get("name") in wanted]

    summary = {
        "total": len(peers),
        "online": sum(1 for p in peers if p.get("reach") == "online"),
        "no_answer": sum(1 for p in peers if p.get("reach") == "no_answer"),
        "unknown": sum(1 for p in peers if p.get("reach") == "unknown"),
    }
    return {
        "checked_at": checked_at,
        "ttl_s": TTL_S,
        "cached": cached,
        "summary": summary,
        "peers": peers,
    }


def reset_cache() -> None:
    """Drop the in-process cache (test hook)."""
    with _CACHE_LOCK:
        _CACHE.update({"expires": 0.0, "checked_at": None, "peers": None})
