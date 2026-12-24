"""Contract tests for seat-activity on the receipt/1 latest answer (WO-20261224-20).

Parity with hermes-mesh 0.1.36 ``ReceiptStore.activity()`` + the adapter
latest attach, per SPEC rev2 (fleet/artifacts/mesh-activity-20261224/SPEC.md).
"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from mesh_core.crypto import generate_keypair, sign_message

from diploid_mesh.receipts import (
    DELIVERED,
    KIND_DSN,
    TURN_ABORTED,
    TURN_COMPLETED,
    TURN_STARTED,
    ReceiptRateLimiter,
    ReceiptStore,
    answer_receipt_query,
    handle_receipt_query,
    make_row,
)

LOCAL = "receiver"


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat()


def _row(mid: str, state: str, sender: str = "peer", at: float | None = None, **kw) -> dict:
    row = make_row(
        message_id=mid,
        target_agent=LOCAL,
        state=state,
        sender=sender,
        session=None,
        reply="yes",
        **kw,
    )
    if at is not None:
        row["at"] = _iso(at)
    return row


def _latest_query(private: str, asker: str) -> tuple[dict, bytes]:
    body = json.dumps({"target_agent": LOCAL, "latest": True}).encode()
    ts = str(time.time())
    signed = f"{ts}\nPOST\n/mesh/receipt\n{asker}\n".encode() + body
    return (
        {
            "x-mesh-from": asker,
            "x-mesh-timestamp": ts,
            "x-mesh-signature": sign_message(private, signed),
        },
        body,
    )


@pytest.fixture
def env(tmp_path: Path):
    mesh = MagicMock()
    private, public = generate_keypair()
    mesh._sender_public_key = MagicMock(return_value=public)
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    return mesh, store, private


def _ask(env, asker: str = "peer") -> tuple[int, dict]:
    mesh, store, private = env
    headers, body = _latest_query(private, asker)
    return handle_receipt_query(
        mesh=mesh,
        store=store,
        limiter=ReceiptRateLimiter(60),
        headers=headers,
        body=body,
        local_agent=LOCAL,
    )


def _direct(store: ReceiptStore, asker: str = "peer") -> dict:
    return answer_receipt_query(
        store=store, asker=asker, payload={"latest": True}, local_agent=LOCAL
    )


# -------------------------------------------------------------- store fold --


def test_activity_empty_store_is_idle(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    assert store.activity() == {"active": None, "last_completed": None}


def test_activity_delivered_is_active(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    at = time.time() - 10
    store.append(_row("m1", DELIVERED, at=at))
    act = store.activity()
    assert act["active"] == {
        "message_id": "m1",
        "from": "peer",
        "state": DELIVERED,
        "at": _iso(at),
    }
    assert act["last_completed"] is None


def test_activity_turn_started_is_active(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("m1", DELIVERED))
    store.append(_row("m1", TURN_STARTED))
    act = store.activity()
    assert act["active"]["state"] == TURN_STARTED


def test_turn_started_beats_later_delivered(tmp_path: Path) -> None:
    """Rev2 gate finding: an executing turn is never displaced by a queued item."""
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("A", DELIVERED, sender="one"))
    store.append(_row("A", TURN_STARTED))
    store.append(_row("B", DELIVERED, sender="two"))
    act = store.activity()
    assert act["active"]["message_id"] == "A"
    assert act["active"]["state"] == TURN_STARTED


def test_newest_turn_started_wins(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("A", TURN_STARTED))
    store.append(_row("B", TURN_STARTED))
    assert store.activity()["active"]["message_id"] == "B"


def test_completed_clears_active(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("m1", TURN_STARTED))
    store.append(_row("m1", TURN_COMPLETED))
    assert store.activity()["active"] is None


def test_last_completed_newest_turn_completed(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    t1 = time.time() - 100
    t2 = time.time() - 50
    store.append(_row("m1", TURN_COMPLETED, at=t1))
    store.append(_row("m2", TURN_COMPLETED, at=t2))
    act = store.activity()
    assert act["last_completed"] == {
        "message_id": "m2",
        "from": "peer",
        "at": _iso(t2),
    }


def test_turn_aborted_is_not_completed(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("m1", TURN_COMPLETED))
    store.append(_row("m2", TURN_ABORTED))
    act = store.activity()
    assert act["active"] is None
    assert act["last_completed"]["message_id"] == "m1"


def test_append_order_never_at(tmp_path: Path) -> None:
    """A later-appended message wins even when its `at` is older."""
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    now = time.time()
    store.append(_row("newer-row", TURN_COMPLETED, at=now - 3600))
    store.append(_row("older-at", TURN_COMPLETED, at=now - 7200))
    assert store.activity()["last_completed"]["message_id"] == "older-at"


def test_crashed_turn_stays_active(tmp_path: Path) -> None:
    """turn_started with no completion keeps active set; at is staleness read."""
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    stale = time.time() - 500
    store.append(_row("crashed", TURN_STARTED, at=stale))
    act = store.activity()
    assert act["active"]["message_id"] == "crashed"
    assert act["active"]["at"] == _iso(stale)


def test_dsn_rows_never_active_or_completed(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("n1", DELIVERED, kind=KIND_DSN))
    store.append(_row("n2", TURN_COMPLETED, kind=KIND_DSN))
    act = store.activity()
    assert act["active"] is None
    assert act["last_completed"] is None


# --------------------------------------------------------- answer attach ----


def test_state_answer_carries_activity(env) -> None:
    _, store, _ = env
    store.append(_row("mine", DELIVERED))
    store.append(_row("mine", TURN_STARTED))
    status, ans = _ask(env)
    assert status == 200 and ans["answer"] == "state"
    assert ans["active"]["message_id"] == "mine"
    assert ans["active"]["state"] == TURN_STARTED
    assert ans["last_completed"] is None


def test_absent_answer_still_carries_seat_activity(env) -> None:
    """Per-seat: an asker with no delivered row sees the seat's activity (AC5/6)."""
    _, store, _ = env
    store.append(_row("other", TURN_STARTED, sender="someone-else"))
    status, ans = _ask(env)
    assert status == 200 and ans["answer"] == "absent"
    assert ans["active"]["message_id"] == "other"


def test_unknown_answer_omits_activity_fields(tmp_path: Path) -> None:
    """Three-valued: fields ABSENT (never null) on unknown answers (AC6)."""
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("m1", TURN_STARTED))
    store._record_failure()
    ans = _direct(store)
    assert ans["answer"] == "unknown"
    assert "active" not in ans
    assert "last_completed" not in ans


def test_message_id_query_untouched(tmp_path: Path) -> None:
    """§A4: by-id answers are not touched."""
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("m1", DELIVERED))
    ans = answer_receipt_query(
        store=store,
        asker="peer",
        payload={"message_id": "m1"},
        local_agent=LOCAL,
    )
    assert ans["answer"] == "state"
    assert "active" not in ans
    assert "last_completed" not in ans


def test_corrupt_store_answers_unknown_without_fields(tmp_path: Path) -> None:
    store = ReceiptStore(tmp_path / "rc", agent_name=LOCAL)
    store.append(_row("m1", TURN_STARTED))
    live = tmp_path / "rc" / f"{LOCAL}.jsonl"
    live.write_text('{"message_id":"m1","state":"turn_started"}\n{torn\n')
    ans = _direct(store)
    assert ans["answer"] == "unknown"
    assert "active" not in ans


def test_activity_same_for_any_asker(env) -> None:
    _, store, _ = env
    store.append(_row("seatwork", TURN_STARTED, sender="peer-seat"))
    _, ans_a = _ask(env, asker="peer")
    _, ans_b = _ask(env, asker="peer")
    assert (
        ans_a["active"]
        == ans_b["active"]
        == {
            "message_id": "seatwork",
            "from": "peer-seat",
            "state": TURN_STARTED,
            "at": ans_a["active"]["at"],
        }
    )
