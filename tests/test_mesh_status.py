"""Contract tests for mesh_status — the family-roster liveness verb (WO-20261224-14)."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from diploid_mesh import status


def _ident(name: str, url: str = "http://peer.example/mesh", **kw: Any) -> SimpleNamespace:
    base = {
        "name": name,
        "role": "agent",
        "platform": "diploid",
        "url": url,
        "allow_loopback": False,
    }
    base.update(kw)
    return SimpleNamespace(**base)


def _mesh(names: list[str]) -> SimpleNamespace:
    return SimpleNamespace(
        private_key="unused-in-tests",
        core_config=SimpleNamespace(agent_name="self-seat", allow_loopback=True),
        config=SimpleNamespace(config=SimpleNamespace(receipt=None)),
        list_peers=lambda: [_ident(n) for n in names],
    )


@pytest.fixture(autouse=True)
def _fresh_cache() -> Any:
    status.reset_cache()
    yield
    status.reset_cache()


def _answer(
    answer: str,
    *,
    state: str | None = None,
    at: str | None = None,
    standing: Any = None,
) -> dict:
    return {
        "protocol": "receipt/1",
        "answer": answer,
        "state": state,
        "message_id": "m-1",
        "at": at,
        "standing": standing,
    }


def _patch_probe(monkeypatch: pytest.MonkeyPatch, table: dict[str, Any]) -> None:
    def fake(mesh: Any, url: str, name: str, allow: bool, timeout_s: float) -> dict:
        outcome = table[name]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(status, "_probe_peer", fake)


def test_state_answer_folds_online_with_per_asker_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    at = datetime.fromtimestamp(time.time() - 30, UTC).isoformat()
    _patch_probe(monkeypatch, {"peer-seat": _answer("state", state="turn_completed", at=at)})
    out = status.build_status(_mesh(["peer-seat"]))
    peer = out["peers"][0]
    assert peer["reach"] == "online"
    assert peer["error"] is None
    assert peer["protocol"] == "receipt/1"
    assert peer["my_last_state"] == "turn_completed"
    assert peer["my_last_message_id"] == "m-1"
    assert 25 <= peer["my_last_age_s"] <= 40


def test_absent_answer_is_online_without_last_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_probe(monkeypatch, {"peer-two": _answer("absent")})
    peer = status.build_status(_mesh(["peer-two"]))["peers"][0]
    assert peer["reach"] == "online"
    assert peer["my_last_state"] is None


def test_peer_answered_unknown_is_unknown_reach(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_probe(monkeypatch, {"peer-seat": _answer("unknown")})
    peer = status.build_status(_mesh(["peer-seat"]))["peers"][0]
    assert peer["reach"] == "unknown"
    assert peer["error"] == "transport"


def test_probe_error_tags_classify(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_probe(
        monkeypatch,
        {
            "a": {"answer": "unknown", "error": "http-404"},
            "b": {"answer": "unknown", "error": "timed out"},
            "c": {"answer": "unknown", "error": "connection refused"},
            "d": {"answer": "unknown", "error": "unparseable"},
        },
    )
    peers = {p["name"]: p for p in status.build_status(_mesh(["a", "b", "c", "d"]))["peers"]}
    assert peers["a"]["reach"] == "unknown" and peers["a"]["error"] == "http-404"
    assert peers["b"]["reach"] == "no_answer" and peers["b"]["error"] == "timeout"
    assert peers["c"]["reach"] == "no_answer" and peers["c"]["error"] == "refused"
    assert peers["d"]["reach"] == "unknown" and peers["d"]["error"] == "unparseable"


def test_reach_is_enum_never_bool_or_null(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_probe(
        monkeypatch,
        {
            "a": _answer("state", state="done", at=None),
            "b": {"answer": "unknown", "error": "timed out"},
        },
    )
    out = status.build_status(_mesh(["a", "b"]))
    for peer in out["peers"]:
        assert peer["reach"] in {"online", "no_answer", "unknown"}
        assert isinstance(peer["reach"], str)


def test_one_peer_exception_never_fails_the_call(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_probe(
        monkeypatch,
        {
            "good": _answer("state", state="done", at=None),
            "bad": RuntimeError("probe exploded"),
        },
    )
    out = status.build_status(_mesh(["good", "bad"]))
    peers = {p["name"]: p for p in out["peers"]}
    assert peers["good"]["reach"] == "online"
    assert peers["bad"]["reach"] == "unknown"
    assert peers["bad"]["error"] == "internal"
    assert out["summary"] == {"total": 2, "online": 1, "no_answer": 0, "unknown": 1}


def test_provenance_and_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def counting(mesh: Any, url: str, name: str, allow: bool, timeout_s: float) -> dict:
        calls.append(name)
        return _answer("absent")

    monkeypatch.setattr(status, "_probe_peer", counting)
    mesh = _mesh(["a", "b"])
    first = status.build_status(mesh)
    assert first["cached"] is False
    assert first["ttl_s"] == status.TTL_S
    second = status.build_status(mesh)
    assert second["cached"] is True
    assert calls == ["a", "b"]


def test_names_filter(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_probe(monkeypatch, {n: _answer("absent") for n in ["a", "b", "c"]})
    out = status.build_status(_mesh(["a", "b", "c"]), {"names": ["b"]})
    assert [p["name"] for p in out["peers"]] == ["b"]
    assert out["summary"]["total"] == 1


def test_build_never_raises_on_roster_failure() -> None:
    mesh = SimpleNamespace(
        private_key=None,
        core_config=SimpleNamespace(agent_name="self-seat"),
        config=SimpleNamespace(config=SimpleNamespace(receipt=None)),
        list_peers=lambda: [_ident("lone", url="")],
    )
    # Empty URL + unusable key: probe must degrade to a tagged record, not raise.
    out = status.build_status(mesh)
    assert out["peers"][0]["reach"] == "unknown"
    assert out["peers"][0]["error"] is not None


def test_peers_sorted_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_probe(monkeypatch, {n: _answer("absent") for n in ["zed", "amy", "moe"]})
    out = status.build_status(_mesh(["zed", "amy", "moe"]))
    assert [p["name"] for p in out["peers"]] == ["amy", "moe", "zed"]
