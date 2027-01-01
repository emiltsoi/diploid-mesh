"""Tests for MeshSendTracker nudge + cap behaviour."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import respx
from httpx import Response

from diploid_mesh.mcp import MeshSendTracker


def _tracker(
    harness_url: str = "http://127.0.0.1:4003",
    max_sends: int = 3,
    suggestion: int = 2,
    state_path: Path | None = None,
) -> MeshSendTracker:
    return MeshSendTracker(
        "mesh:test",
        harness_url,
        state_path or Path("fake_mesh_state.json"),
        None,
        max_sends,
        suggestion,
    )


@respx.mock
def test_tracker_allows_until_cap_and_nudges(tmp_path: Path) -> None:
    state = tmp_path / "test_mesh_state_yes.json"
    state.write_text(json.dumps({"current_mesh": {"reply": "yes"}}))
    route = respx.get("http://127.0.0.1:4003/turn/mesh:test").mock(
        return_value=Response(
            200,
            json={
                "chat_id": "mesh:test",
                "status": "running",
                "start_time": 100.0,
            },
        )
    )
    tracker = _tracker(max_sends=3, suggestion=2, state_path=state)
    assert tracker.allowed() == (True, None)
    assert tracker.allowed() == (
        True,
        (
            "You have sent 2 mesh message(s) this turn. "
            "If you are done, use reply=end on the next send to close the thread."
        ),
    )
    assert tracker.allowed() == (
        True,
        (
            "This is the last mesh_send allowed this turn. "
            "If you are done, use reply=end to close the thread."
        ),
    )
    assert tracker.allowed() == (False, "Mesh send budget (3) exceeded for this turn.")
    assert route.called


@respx.mock
def test_tracker_allows_send_on_reply_end_turn(tmp_path: Path) -> None:
    """A turn woken by reply=end may still send — the contract allows a new
    thread with a fresh ref; closed-thread refs are rejected downstream as
    THREAD_CLOSED, not gated here on the inbound flag."""
    state = tmp_path / "test_mesh_state_end.json"
    state.write_text(json.dumps({"current_mesh": {"reply": "end"}}))
    route = respx.get("http://127.0.0.1:4003/turn/mesh:test").mock(
        return_value=Response(
            200,
            json={
                "chat_id": "mesh:test",
                "status": "running",
                "start_time": 100.0,
            },
        )
    )
    tracker = _tracker(state_path=state)
    assert tracker.allowed() == (True, None)
    assert route.called


@respx.mock
def test_tracker_allows_reply_no_until_cap(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"current_mesh": {"reply": "no"}}))
    respx.get("http://127.0.0.1:4003/turn/mesh:test").mock(
        return_value=Response(
            200,
            json={
                "chat_id": "mesh:test",
                "status": "running",
                "start_time": 100.0,
            },
        )
    )
    tracker = _tracker(max_sends=3, suggestion=2, state_path=state)
    assert tracker.allowed()[0] is True
    hint = tracker.allowed()[1]
    assert hint and "reply=end" in hint


def test_load_state_survives_huge_int(tmp_path: Path) -> None:
    """json.loads raises plain ValueError (not JSONDecodeError) on ints past
    the 4300-digit cap — a malformed/corrupt state file must degrade to {}
    rather than kill the tracker. Hermes parity: pending() same class."""
    state = tmp_path / "huge_state.json"
    state.write_text('{"n": ' + "9" * 5000 + "}")
    tracker = _tracker(state_path=state)
    assert tracker._load_state() == {}


def test_tracker_broker_turn_state_uses_scoped_route_and_header(tmp_path: Path) -> None:
    tracker = MeshSendTracker(
        "mesh:test",
        "http://harness",
        tmp_path / "state.json",
        "general-key",
        3,
        2,
        broker_token="broker-token",
    )
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {"chat_id": "mesh:test", "status": "idle", "start_time": None}
    client = MagicMock()
    client.get.return_value = response
    tracker._client = client

    assert tracker._turn_status()["status"] == "idle"
    client.get.assert_called_once_with(
        "/broker/mesh/turn-state/mesh:test",
        params={"wait": "0"},
        headers={"Content-Type": "application/json", "X-Broker-Token": "broker-token"},
    )


def test_tracker_broker_notify_uses_scoped_route_and_header(tmp_path: Path) -> None:
    tracker = MeshSendTracker(
        "chat-1",
        "http://harness",
        tmp_path / "state.json",
        "general-key",
        3,
        2,
        broker_token="broker-token",
    )
    client = MagicMock()
    tracker._client = client

    tracker.notify_telegram(
        sender="theia",
        recipient="peer-agent",
        body="hello",
        action="info",
        reply="end",
        msg_id="msg-1",
    )

    client.post.assert_called_once()
    assert client.post.call_args.args[0] == "/broker/mesh/notify/chat-1"
    assert client.post.call_args.kwargs["headers"]["X-Broker-Token"] == "broker-token"
    assert "X-API-Key" not in client.post.call_args.kwargs["headers"]
