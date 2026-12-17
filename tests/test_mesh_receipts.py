"""receipt/1 protocol tests — store, endpoint pipeline, send-side block.

Wire contract (SPEC rev6 Part A): answers carry ``answer``
(state|unknown|absent) + ``protocol``; state answers add
state/session/sessions/ambiguous/at/age_s/reply. Refusals raise
ReceiptHTTPError (401→429→400→unknown-before-403→200).
"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from diploid_agent.config import MeshConfig, MeshReceiptConfig
from mesh_core import generate_keypair, sign_message
from mesh_core.crypto import verify_message
from mesh_core.identity import MeshIdentity

from diploid_mesh.config import DiploidMeshConfig
from diploid_mesh.core import DiploidMesh
from diploid_mesh.receipts import (
    DELIVERED,
    KIND_DSN,
    TURN_ABORTED,
    TURN_COMPLETED,
    TURN_STARTED,
    ReceiptHTTPError,
    ReceiptRateLimiter,
    ReceiptStore,
    build_receipt_query,
    handle_receipt_query,
    make_row,
    mesh_message_metas,
    predecessor_echo,
    receipt_url_for,
    should_block,
)

LOCAL = "receiver"


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat()


def _mesh(tmp_path: Path, receipt: MeshReceiptConfig | None = None) -> DiploidMesh:
    cfg = MeshConfig(
        agent_name=LOCAL,
        private_key_path=tmp_path / "receiver.pem",
        vault_path=tmp_path / "vault",
        allow_loopback=True,
        receipt=receipt or MeshReceiptConfig(enabled=True),
    )
    return DiploidMesh(DiploidMeshConfig(cfg))


def _register(mesh: DiploidMesh, sender: str, public_pem: str, url: str = "") -> None:
    mesh.vault.save(
        sender,
        MeshIdentity(
            id=sender,
            name=sender,
            role="agent",
            description="t",
            url=url,
            public_key=public_pem,
        ),
    )


def _query(
    *,
    sender_private: str,
    asker: str,
    target: str = LOCAL,
    mid: str | None = "msg-1",
    latest: bool | None = None,
    extra: dict | None = None,
    ts: str | None = None,
) -> tuple[dict, bytes]:
    req: dict = {"target_agent": target}
    if mid is not None:
        req["message_id"] = mid
    if latest is not None:
        req["latest"] = latest
    if extra:
        req.update(extra)
    body = json.dumps(req).encode()
    ts = ts or str(time.time())
    signed = f"{ts}\nPOST\n/mesh/receipt\n{asker}\n".encode() + body
    return (
        {
            "x-mesh-from": asker,
            "x-mesh-timestamp": ts,
            "x-mesh-signature": sign_message(sender_private, signed),
        },
        body,
    )


def _ask(mesh, store, headers, body, local=LOCAL):
    return handle_receipt_query(
        mesh=mesh,
        store=store,
        limiter=ReceiptRateLimiter(60),
        headers=headers,
        body=body,
        local_agent=local,
    )


def _row(mid="msg-1", state=DELIVERED, sender="peer", session=None, reply="yes", **kw):
    return make_row(
        message_id=mid,
        target_agent=LOCAL,
        state=state,
        session=session,
        sender=sender,
        reply=reply,
        **kw,
    )


# ------------------------------------------------------------------ store --


def test_append_oserror_marks_failure(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    (tmp_path / "rc" / f"{LOCAL}.jsonl").mkdir()  # open("a") -> IsADirectoryError
    assert store.append(_row()) is False
    assert store.failure_seq == 1
    assert (tmp_path / "rc" / f"{LOCAL}.write-failures.json").exists()


def test_append_and_latest_for(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    assert store.append(_row())
    assert store.append(_row(state=TURN_STARTED, session="sess"))
    latest = store.latest_for("msg-1")
    assert latest["state"] == TURN_STARTED and latest["session"] == "sess"


def test_clear_failures(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store._record_failure()
    assert store.failure_seq == 1
    ok, err = store.clear_failures()
    assert ok and err is None
    # count resets; failure_seq is monotonic (the refusal-suppression gate)
    assert store.write_failures == 0 and store.failure_seq == 1


def test_clear_failures_marker_persists(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store._record_failure()
    with patch.object(Path, "unlink", side_effect=OSError("denied")):
        ok, err = store.clear_failures()
    assert ok is False and err
    assert store.failure_seq == 1


def test_sessions_for_ambiguity(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row(state=TURN_STARTED, session="s1"))
    store.append(_row(state=TURN_ABORTED, session="s1"))
    store.append(_row(state=TURN_STARTED, session="s2"))
    assert store.sessions_for("msg-1") == ["s1", "s2"]


# --------------------------------------------------------------- endpoint --


@pytest.fixture
def env(tmp_path: Path):
    mesh = _mesh(tmp_path)
    private, public = generate_keypair()
    _register(mesh, "peer", public)
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    return mesh, store, private


def test_missing_headers_401(env) -> None:
    mesh, store, _ = env
    with pytest.raises(ReceiptHTTPError) as ei:
        _ask(mesh, store, {}, b"{}")
    assert ei.value.status == 401


def test_wrong_signing_string_401(env) -> None:
    mesh, store, private = env
    ts = str(time.time())
    body = json.dumps({"target_agent": LOCAL, "message_id": "m"}).encode()
    # legacy receive-path input {ts}\n{body} must NOT verify
    sig = sign_message(private, f"{ts}\n".encode() + body)
    headers = {"x-mesh-from": "peer", "x-mesh-timestamp": ts, "x-mesh-signature": sig}
    with pytest.raises(ReceiptHTTPError) as ei:
        _ask(mesh, store, headers, body)
    assert ei.value.status == 401


def test_malformed_body_400(env) -> None:
    mesh, store, private = env
    ts = str(time.time())
    body = b"not json"
    sig = sign_message(private, f"{ts}\nPOST\n/mesh/receipt\npeer\n".encode() + body)
    headers = {"x-mesh-from": "peer", "x-mesh-timestamp": ts, "x-mesh-signature": sig}
    with pytest.raises(ReceiptHTTPError) as ei:
        _ask(mesh, store, headers, body)
    assert ei.value.status == 400


@pytest.mark.parametrize(
    "req",
    [
        {"target_agent": LOCAL},  # neither
        {"target_agent": LOCAL, "message_id": "m", "latest": True},  # both
        {"target_agent": LOCAL, "latest": False},  # latest not true
        {"target_agent": LOCAL, "message_id": 5},  # mid not str
        {"target_agent": LOCAL, "message_id": "m", "zzz": 1},  # unknown key
        {"target_agent": "other", "message_id": "m"},  # wrong target
        {"message_id": "m"},  # no target_agent
    ],
)
def test_bad_shapes_400(env, req: dict) -> None:
    mesh, store, private = env
    body = json.dumps(req).encode()
    ts = str(time.time())
    sig = sign_message(private, f"{ts}\nPOST\n/mesh/receipt\npeer\n".encode() + body)
    headers = {"x-mesh-from": "peer", "x-mesh-timestamp": ts, "x-mesh-signature": sig}
    with pytest.raises(ReceiptHTTPError) as ei:
        _ask(mesh, store, headers, body)
    assert ei.value.status == 400


def test_swapped_from_header_401(env) -> None:
    """V7c: signed as peer, claims to be eve — the asker is bound into the
    signed string, so verification against eve's key fails."""
    mesh, store, private = env
    _, epub = generate_keypair()
    _register(mesh, "eve", epub)
    ts = str(time.time())
    body = json.dumps({"target_agent": LOCAL, "message_id": "m"}).encode()
    sig = sign_message(private, f"{ts}\nPOST\n/mesh/receipt\neve\n".encode() + body)
    headers = {"x-mesh-from": "eve", "x-mesh-timestamp": ts, "x-mesh-signature": sig}
    with pytest.raises(ReceiptHTTPError) as ei:
        _ask(mesh, store, headers, body)
    assert ei.value.status == 401


def test_stale_timestamp_401(env) -> None:
    """V7d: timestamp outside the ±300 s window."""
    mesh, store, private = env
    ts = str(time.time() - 301)
    body = json.dumps({"target_agent": LOCAL, "message_id": "m"}).encode()
    sig = sign_message(private, f"{ts}\nPOST\n/mesh/receipt\npeer\n".encode() + body)
    headers = {"x-mesh-from": "peer", "x-mesh-timestamp": ts, "x-mesh-signature": sig}
    with pytest.raises(ReceiptHTTPError) as ei:
        _ask(mesh, store, headers, body)
    assert ei.value.status == 401


def test_wrong_asker_403(env) -> None:
    mesh, store, _ = env
    epriv, epub = generate_keypair()
    _register(mesh, "eve", epub)
    store.append(_row(sender="peer"))  # peer's receipt, eve asking
    headers, body = _query(sender_private=epriv, asker="eve")
    with pytest.raises(ReceiptHTTPError) as ei:
        _ask(mesh, store, headers, body)
    assert ei.value.status == 403


def test_unknown_before_403(env) -> None:
    """Corrupt store answers unknown REGARDLESS of entitlement (A6.5)."""
    mesh, store, _ = env
    epriv, epub = generate_keypair()
    _register(mesh, "eve", epub)
    store.append(_row(sender="peer"))
    with open(store._live, "a") as f:
        f.write("{corrupt\n")
    headers, body = _query(sender_private=epriv, asker="eve")
    status, ans = _ask(mesh, store, headers, body)
    assert status == 200 and ans["answer"] == "unknown"


def test_absent_answer(env) -> None:
    mesh, store, private = env
    headers, body = _query(sender_private=private, asker="peer", mid="nope")
    status, ans = _ask(mesh, store, headers, body)
    assert status == 200 and ans["answer"] == "absent" and ans["message_id"] == "nope"


def test_state_answer_delivered(env) -> None:
    mesh, store, private = env
    store.append(_row())
    headers, body = _query(sender_private=private, asker="peer")
    status, ans = _ask(mesh, store, headers, body)
    assert status == 200
    assert ans["answer"] == "state" and ans["state"] == DELIVERED
    assert ans["session"] is None and ans["sessions"] == []
    assert ans["reply"] == "yes" and ans["ambiguous"] is False
    assert ans["protocol"] == "receipt/1" and ans["age_s"] >= 0


def test_state_answer_turn_completed(env) -> None:
    mesh, store, private = env
    store.append(_row())
    store.append(_row(state=TURN_STARTED, session="sess"))
    store.append(_row(state=TURN_COMPLETED, session="sess"))
    headers, body = _query(sender_private=private, asker="peer")
    _, ans = _ask(mesh, store, headers, body)
    assert ans["state"] == TURN_COMPLETED and ans["session"] == "sess"


def test_state_answer_aborted(env) -> None:
    mesh, store, private = env
    store.append(_row())
    store.append(_row(state=TURN_ABORTED, session=None))
    headers, body = _query(sender_private=private, asker="peer")
    _, ans = _ask(mesh, store, headers, body)
    assert ans["state"] == TURN_ABORTED and ans["session"] is None


def test_latest_query_selects_latest_delivered(env) -> None:
    mesh, store, private = env
    store.append(_row(mid="old"))
    store.append(_row(mid="old", state=TURN_COMPLETED, session="s"))
    time.sleep(0.01)
    store.append(_row(mid="new"))
    store.append(_row(mid="new", state=TURN_STARTED, session="s2"))
    # C-8: a DSN appended LAST is never eligible for `latest`
    store.append(
        make_row(
            message_id="dsn-9",
            target_agent=LOCAL,
            state=DELIVERED,
            session=None,
            sender="peer",
            reply="no",
            kind=KIND_DSN,
        )
    )
    headers, body = _query(sender_private=private, asker="peer", mid=None, latest=True)
    _, ans = _ask(mesh, store, headers, body)
    assert ans["answer"] == "state" and ans["message_id"] == "new"
    assert ans["state"] == TURN_STARTED


def test_latest_query_absent(env) -> None:
    mesh, store, private = env
    headers, body = _query(sender_private=private, asker="peer", mid=None, latest=True)
    _, ans = _ask(mesh, store, headers, body)
    assert ans["answer"] == "absent"


def test_unknown_when_row_predates_failure(env) -> None:
    mesh, store, private = env
    store.append(_row(state=TURN_COMPLETED, session="s"))
    store._record_failure()  # failure AFTER the row => row unconfirmed (A5.1)
    headers, body = _query(sender_private=private, asker="peer")
    _, ans = _ask(mesh, store, headers, body)
    assert ans["answer"] == "unknown"
    assert ans["receipt_write_failures"] == 1


def test_rate_limit_429(env) -> None:
    mesh, store, private = env
    limiter = ReceiptRateLimiter(2)
    headers, body = _query(sender_private=private, asker="peer")
    assert _ask(mesh, store, headers, body)  # limiter param is inside _ask — use direct call
    for _ in range(2):
        handle_receipt_query(
            mesh=mesh,
            store=store,
            limiter=limiter,
            headers=headers,
            body=body,
            local_agent=LOCAL,
        )
    with pytest.raises(ReceiptHTTPError) as ei:
        handle_receipt_query(
            mesh=mesh,
            store=store,
            limiter=limiter,
            headers=headers,
            body=body,
            local_agent=LOCAL,
        )
    assert ei.value.status == 429


# ------------------------------------------------------------- send side --


def test_receipt_url_for() -> None:
    assert receipt_url_for("https://h/mesh") == "https://h/receipt"
    assert receipt_url_for("https://h:8443/a/b/mesh") == "https://h:8443/a/b/receipt"
    assert receipt_url_for("https://h") == "https://h/mesh/receipt"


def test_build_receipt_query_signs_exact_bytes() -> None:
    private, public = generate_keypair()
    body, headers = build_receipt_query(private_key_pem=private, asker="me", target_agent="peer")
    assert json.loads(body) == {"latest": True, "target_agent": "peer"}
    signed = (
        f"{headers['X-Mesh-Timestamp']}\nPOST\n/mesh/receipt\n{headers['X-Mesh-From']}\n"
    ).encode() + body
    assert verify_message(public, signed, headers["X-Mesh-Signature"])


def test_should_block_truth_table() -> None:
    pred = {
        "answer": "state",
        "message_id": "m",
        "reply": "yes",
        "state": TURN_STARTED,
        "session": "s",
        "age_s": 5,
    }
    # blocks: reply=yes predecessor still in-flight
    assert should_block(reply="yes", action="do", ref=None, predecessor=pred, max_age_s=900)
    # terminator with ref is exempt
    assert (
        should_block(reply="end", action="info", ref="m", predecessor=pred, max_age_s=900) is None
    )
    # reply=end without ref is NOT exempt
    assert should_block(reply="end", action="info", ref=None, predecessor=pred, max_age_s=900)
    # terminal predecessor lets the send through
    for st in (TURN_COMPLETED, TURN_ABORTED):
        p = {**pred, "state": st}
        assert (
            should_block(reply="yes", action="do", ref=None, predecessor=p, max_age_s=900) is None
        )
    # reply=no predecessor, no predecessor, absent answer — all pass
    assert (
        should_block(
            reply="yes", action="do", ref=None, predecessor={**pred, "reply": "no"}, max_age_s=900
        )
        is None
    )
    assert should_block(reply="yes", action="do", ref=None, predecessor=None, max_age_s=900) is None
    assert (
        should_block(
            reply="yes", action="do", ref=None, predecessor={"answer": "absent"}, max_age_s=900
        )
        is None
    )
    # V16 boundary: 899 blocks, 900 passes (age_s >= T decays)
    assert should_block(
        reply="yes", action="do", ref=None, predecessor={**pred, "age_s": 899}, max_age_s=900
    )
    old = {**pred, "age_s": 901}
    assert should_block(reply="yes", action="do", ref=None, predecessor=old, max_age_s=900) is None
    assert (
        should_block(
            reply="yes", action="do", ref=None, predecessor={**pred, "age_s": 900}, max_age_s=900
        )
        is None
    )


def test_send_blocked_returns_flat_refusal(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _, public = generate_keypair()
    _register(mesh, "peer", public, url="https://peer.example/mesh")
    pred = {
        "answer": "state",
        "message_id": "mid-9",
        "state": DELIVERED,
        "session": None,
        "age_s": 3,
        "reply": "yes",
    }
    mesh._query_predecessor = lambda *a, **kw: pred
    result = mesh.send("peer", "hello")
    assert result.error == "predecessor_unprocessed"
    d = result.detail
    assert d["target_agent"] == "peer" and d["message_id"] == "mid-9"
    assert d["state"] == DELIVERED and d["nothing_sent"] is True
    assert d["retry_after_s"] >= 0 and "wait" in d["hint"]
    assert result.journal_delivery_state == "outbound-local-refused"


def test_send_no_target_skips_block(tmp_path: Path) -> None:
    """Unknown recipient has no URL — no query, no block machinery."""
    mesh = _mesh(tmp_path)
    mesh._query_predecessor = lambda *a, **kw: (_ for _ in ()).throw(AssertionError("called"))
    result = mesh.send("ghost", "hi")
    assert result.error != "predecessor_unprocessed"


def test_send_unknown_predecessor_proceeds(tmp_path: Path) -> None:
    """V15/V18: unknown (absent/404/timeout/unrecognised) never blocks."""
    mesh = _mesh(tmp_path)
    _, public = generate_keypair()
    _register(mesh, "peer", public, url="https://peer.example/mesh")
    mesh._query_predecessor = lambda *a, **kw: None
    result = mesh.send("peer", "hello")
    # transport fails (no real peer) — but NOT via the receipt block
    assert result.error != "predecessor_unprocessed"
    assert result.predecessor == {
        "message_id": None,
        "target_agent": "peer",
        "session": None,
        "state": None,
        "age_s": None,
        "ambiguous": False,
    }


def test_predecessor_echo() -> None:
    echo = predecessor_echo(None, target_agent="peer")
    assert echo == {
        "message_id": None,
        "target_agent": "peer",
        "session": None,
        "state": None,
        "age_s": None,
        "ambiguous": False,
    }
    ans = {
        "answer": "state",
        "message_id": "m",
        "state": TURN_COMPLETED,
        "session": "s",
        "age_s": 12,
        "ambiguous": True,
    }
    echo = predecessor_echo(ans, target_agent="peer")
    assert echo["message_id"] == "m" and echo["state"] == TURN_COMPLETED
    assert echo["ambiguous"] is True


def test_mesh_message_metas_fanout() -> None:
    metas = mesh_message_metas(
        {
            "messages": [
                {"mesh": {"message_id": "a", "sender": "p1"}},
                {"mesh": {"message_id": "b", "sender": "p2"}},
                {"nomesh": True},
            ]
        },
        "mesh_digest",
    )
    assert {m["message_id"] for m in metas} == {"a", "b"}
    single = mesh_message_metas({"mesh": {"message_id": "x", "ref": "r"}}, "mesh")
    assert len(single) == 1 and single[0]["ref"] == "r"
    assert mesh_message_metas({"mesh": {"message_id": "x"}}, "auto_continue") == []
