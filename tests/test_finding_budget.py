"""standing/1 (WO-20261221-5, SPEC Part A) — VECTORS.md as executable tests.

V1–V5 (parsing) are inherited from ``mesh_core.envelope`` — these cases pin
that the diploid surface actually parses/builds through it. B1–B8 exercise
the §A4 exchange budget through ``DiploidMesh.send`` with the transport and
the predecessor query stubbed; H1–H2b cover the two advert surfaces and the
§A6 carrier.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pytest
from diploid_agent.config import MeshConfig, MeshReceiptConfig
from mesh_core import MeshEnvelope, parse_envelope
from mesh_core.delivery import DeliveryResult
from mesh_core.exceptions import EnvelopeError
from mesh_core.identity import MeshIdentity

from diploid_mesh import finding_budget
from diploid_mesh.config import DiploidMeshConfig
from diploid_mesh.core import DiploidMesh
from diploid_mesh.mcp import DiploidMeshMcpServer

LOCAL = "linda"
PEER = "cleopatra"
PATH_X = "fleet/shared/scripts/x.py"
PATH_Y = "fleet/shared/scripts/y.py"
SHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
ABOUT = f"{PATH_X}@{SHA}"
CID = "C-0123456789abcdef"

STANDING_ANSWER = {
    "answer": "absent",
    "protocol": "receipt/1",
    "target_agent": PEER,
    "standing": "standing/1",
}


def _mesh(tmp_path: Path, name: str = LOCAL) -> DiploidMesh:
    cfg = MeshConfig(
        agent_name=name,
        private_key_path=tmp_path / f"{name}.pem",
        vault_path=tmp_path / "vault",
        allow_loopback=True,
        receipt=MeshReceiptConfig(enabled=True),
    )
    return DiploidMesh(DiploidMeshConfig(cfg))


def _register_peer(mesh: DiploidMesh, name: str, url: str = "http://127.0.0.1:9/mesh") -> None:
    mesh.vault.save(
        name,
        MeshIdentity(
            id=name,
            name=name,
            role="agent",
            description="test",
            url=url,
            public_key="",
            allow_loopback=True,
        ),
    )


def _wire(
    mesh: DiploidMesh,
    *,
    answer: dict | None = STANDING_ANSWER,
    fail: bool = False,
) -> list[MeshEnvelope]:
    """Stub the predecessor query and capture delivered envelopes."""
    sent: list[MeshEnvelope] = []
    mesh._query_predecessor = lambda *a, **k: answer  # type: ignore[method-assign]

    def _send(envelope, target_url, **kw):
        sent.append(envelope)
        if fail:
            return DeliveryResult(error="unreachable")
        return DeliveryResult(delivery_id=f"d-{len(sent)}")

    mesh.delivery.send = _send  # type: ignore[method-assign]
    return sent


def _count(mesh: DiploidMesh, peer: str, path: str | None) -> int:
    return finding_budget.count_for(peer, path, vault_path=mesh.core_config.vault_path)


def _ledger(mesh: DiploidMesh) -> dict:
    path = finding_budget.ledger_path(mesh.core_config.vault_path)
    return json.loads(path.read_text())


# ---------------------------------------------------------------------------
# V1–V5 — parsing (inherited from mesh_core; pinned on the diploid surface)
# ---------------------------------------------------------------------------


def _parse(tokens: str) -> MeshEnvelope:
    text = f"[mesh][from:a][to:b][id:m-1][action:do][reply:yes]{tokens} body"
    return parse_envelope(text)


def test_v1_about_round_trip() -> None:
    env = _parse(f"[about:{ABOUT}]")
    assert env.about == ABOUT


@pytest.mark.parametrize(
    "fragment",
    [
        f"[about:{PATH_X}]",  # V1b no @
        f"[about:{PATH_X}@deadbeef]",  # V1c short sha
        f"[about:{SHA}]",  # V1d sha only
        f"[about:/etc/passwd@{SHA}]",  # V1e absolute path
        f"[about:{PATH_X}@{SHA.upper()}]",  # V1f uppercase hex
    ],
)
def test_v1_malformed_about_rejected(fragment: str) -> None:
    with pytest.raises(EnvelopeError):
        _parse(fragment)


def test_v2_claim_round_trip() -> None:
    env = _parse(f"[claim:{CID}]")
    assert env.claim == CID


def test_v2b_malformed_claim_rejected() -> None:
    with pytest.raises(EnvelopeError):
        _parse("[claim:C-xyz]")


def test_v3_finding_round_trip() -> None:
    env = _parse("[finding:1]")
    assert env.finding == "1"


@pytest.mark.parametrize("fragment", ["[finding:0]", "[finding:yes]", "[finding:]"])
def test_v3b_malformed_finding_rejected(fragment: str) -> None:
    with pytest.raises(EnvelopeError):
        _parse(fragment)


def test_v4_unknown_token_rejected() -> None:
    with pytest.raises(EnvelopeError):
        _parse("[unknown:x]")


def test_v5_no_tokens_parse_as_none() -> None:
    env = _parse("")
    assert env.about is None and env.claim is None and env.finding is None


def test_full_envelope_build_parse_round_trip() -> None:
    env = MeshEnvelope(
        sender="a",
        recipient="b",
        msg_id="m-1",
        action="do",
        reply="yes",
        about=ABOUT,
        claim=CID,
        finding="1",
        body="finding text",
    )
    parsed = parse_envelope(env.build())
    assert parsed.about == ABOUT
    assert parsed.claim == CID
    assert parsed.finding == "1"
    assert parsed.body == "finding text"


# ---------------------------------------------------------------------------
# B1–B8 — the §A4 exchange budget
# ---------------------------------------------------------------------------


def test_b1_third_finding_refused_nothing_sent(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    sent = _wire(mesh)

    r1 = mesh.send(PEER, "f1", about=ABOUT, finding="1")
    r2 = mesh.send(PEER, "f2", about=ABOUT, finding="1")
    r3 = mesh.send(PEER, "f3", about=ABOUT, finding="1")

    assert r1.error is None and r2.error is None
    assert r3.error == "finding_budget_exhausted"
    assert r3.detail == {
        "target_agent": PEER,
        "path": PATH_X,
        "key": "pair-path",
        "count": 2,
        "limit": 2,
        "nothing_sent": True,
        "hint": (
            "file a WO row about this path at the ledger door (:8892), "
            "then resend with finding_budget_reset=<WO id>"
        ),
    }
    assert len(sent) == 2  # nothing delivered on the refusal
    assert _count(mesh, PEER, PATH_X) == 2


def test_b2_different_path_is_fresh(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _wire(mesh)
    mesh.send(PEER, "f1", about=ABOUT, finding="1")
    mesh.send(PEER, "f2", about=ABOUT, finding="1")
    r = mesh.send(PEER, "f3", about=f"{PATH_Y}@{SHA}", finding="1")
    assert r.error is None
    assert _count(mesh, PEER, PATH_Y) == 1


def test_b3_different_peer_is_fresh(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _register_peer(mesh, "hotaru")
    _wire(mesh)
    mesh.send(PEER, "f1", about=ABOUT, finding="1")
    mesh.send(PEER, "f2", about=ABOUT, finding="1")
    r = mesh.send("hotaru", "f3", about=ABOUT, finding="1")
    assert r.error is None
    assert _count(mesh, "hotaru", PATH_X) == 1


def test_b4_inbound_finding_counts_under_same_key(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _wire(mesh)
    mesh.send(PEER, "f1", about=ABOUT, finding="1")
    mesh.send(PEER, "f2", about=ABOUT, finding="1")
    # An accepted inbound finding=1 from the peer increments the same
    # (unordered pair, path) key — the pair view is symmetric.
    inbound = parse_envelope(
        MeshEnvelope(
            sender=PEER,
            recipient=LOCAL,
            msg_id="in-1",
            action="do",
            reply="yes",
            about=ABOUT,
            finding="1",
            body="their finding",
        ).build()
    )
    mesh.note_inbound_finding(inbound)
    assert _count(mesh, PEER, PATH_X) == 3
    r = mesh.send(PEER, "f3", about=ABOUT, finding="1")
    assert r.error == "finding_budget_exhausted"
    assert r.detail["count"] == 3
    # A non-finding inbound adds nothing.
    inbound_plain = parse_envelope(
        MeshEnvelope(
            sender=PEER,
            recipient=LOCAL,
            msg_id="in-2",
            action="do",
            reply="yes",
            about=ABOUT,
            body="plain",
        ).build()
    )
    mesh.note_inbound_finding(inbound_plain)
    assert _count(mesh, PEER, PATH_X) == 3


def test_b5_no_about_keys_on_pair(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _wire(mesh)
    mesh.send(PEER, "f1", finding="1")
    mesh.send(PEER, "f2", finding="1")
    r = mesh.send(PEER, "f3", finding="1")
    assert r.error == "finding_budget_exhausted"
    assert r.detail["path"] is None
    assert r.detail["key"] == "pair"
    assert r.detail["count"] == 2


def test_b6_reset_records_and_reopens(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _wire(mesh)
    mesh.send(PEER, "f1", about=ABOUT, finding="1")
    mesh.send(PEER, "f2", about=ABOUT, finding="1")
    r = mesh.send(
        PEER,
        "f3",
        about=ABOUT,
        finding="1",
        finding_budget_reset="WO-20261219-1",
    )
    assert r.error is None
    ledger = _ledger(mesh)
    assert ledger["resets"] == [
        {
            "peer": PEER,
            "path": PATH_X,
            "at": pytest.approx(time.time(), abs=5),
            "wo_id": "WO-20261219-1",
        }
    ]
    # zeroed, then this send counted: next finding accepted, third refused.
    assert _count(mesh, PEER, PATH_X) == 1
    assert mesh.send(PEER, "f4", about=ABOUT, finding="1").error is None
    assert mesh.send(PEER, "f5", about=ABOUT, finding="1").error == ("finding_budget_exhausted")


def test_b7_non_finding_never_counted(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _wire(mesh)
    mesh.send(PEER, "f1", about=ABOUT, finding="1")
    mesh.send(PEER, "f2", about=ABOUT, finding="1")
    # reply=yes message without finding=1: accepted, never counted.
    r = mesh.send(PEER, "ordinary", about=ABOUT, claim=CID)
    assert r.error is None
    assert _count(mesh, PEER, PATH_X) == 2


def test_b8_transport_failed_finding_never_counted(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _wire(mesh, fail=True)
    r = mesh.send(PEER, "f1", about=ABOUT, finding="1")
    assert r.error == "unreachable"
    assert _count(mesh, PEER, PATH_X) == 0


def test_recipient_refusal_never_counted(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    _wire(mesh)
    mesh.delivery.send = lambda env, url, **kw: DeliveryResult(  # type: ignore[method-assign]
        error="busy", detail={"reason": "busy"}
    )
    r = mesh.send(PEER, "f1", about=ABOUT, finding="1")
    assert r.error == "busy"
    assert _count(mesh, PEER, PATH_X) == 0


# ---------------------------------------------------------------------------
# H1 — mesh_health advert
# ---------------------------------------------------------------------------


def _server(tmp_path: Path, chat_id: str = "12345") -> DiploidMeshMcpServer:
    mesh_cfg = MeshConfig(
        agent_name=LOCAL,
        private_key_path=tmp_path / "test.pem",
        vault_path=tmp_path / "vault",
        allow_loopback=True,
        chat_map={"chat": chat_id},
    )
    args = argparse.Namespace(
        chat_id=chat_id,
        sessions_root=str(tmp_path / "sessions"),
        state_file="chat_mesh_state.json",
        harness_url="",
    )
    return DiploidMeshMcpServer(DiploidMeshConfig(mesh_cfg), args)


def test_h1_mesh_health_carries_standing(tmp_path: Path) -> None:
    server = _server(tmp_path)
    resp = server._handle(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "mesh_health", "arguments": {}},
        }
    )
    text = resp["result"]["content"][0]["text"]
    assert "Standing: standing/1" in text
    assert "Finding-budget write failures: 0" in text


# ---------------------------------------------------------------------------
# H2/H2b — the §A6 carrier
# ---------------------------------------------------------------------------


def test_h2_standing_answer_emits_tokens(tmp_path: Path) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    sent = _wire(mesh, answer=STANDING_ANSWER)
    mesh.send(PEER, "f", about=ABOUT, claim=CID, finding="1")
    env = sent[0]
    assert env.about == ABOUT and env.claim == CID and env.finding == "1"
    built = env.build()
    assert f"[about:{ABOUT}]" in built and f"[claim:{CID}]" in built
    assert "[finding:1]" in built
    assert _count(mesh, PEER, PATH_X) == 1


@pytest.mark.parametrize(
    "answer",
    [
        {"answer": "absent", "protocol": "receipt/1", "target_agent": PEER},
        {"answer": "unknown", "protocol": "receipt/1", "target_agent": PEER},
        {
            "answer": "absent",
            "protocol": "receipt/1",
            "target_agent": PEER,
            "standing": "standing/2",
        },
        None,
    ],
    ids=["no-standing", "unknown", "other-standing", "no-answer"],
)
def test_h2b_without_standing_tokens_omitted(tmp_path: Path, answer: dict | None) -> None:
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    sent = _wire(mesh, answer=answer)
    r = mesh.send(PEER, "f", about=ABOUT, claim=CID, finding="1")
    assert r.error is None  # the message still goes
    env = sent[0]
    assert env.about is None and env.claim is None and env.finding is None
    built = env.build()
    assert "[about:" not in built and "[claim:" not in built and "[finding:" not in built
    # A finding not carried is not counted.
    assert _count(mesh, PEER, PATH_X) == 0


def test_predecessor_query_returns_absent_answer(tmp_path: Path) -> None:
    """_query_predecessor must surface `absent`/`unknown` answers — the §A6
    carrier read needs the dict even when there is no predecessor state."""
    mesh = _mesh(tmp_path)
    _register_peer(mesh, PEER)
    body = json.dumps(
        {"answer": "absent", "protocol": "receipt/1", "standing": "standing/1"}
    ).encode()

    from unittest import mock

    with (
        mock.patch("mesh_core.delivery._pinned_request", return_value=body),
        mock.patch("mesh_core.delivery._resolve_target_url", side_effect=lambda u, **k: (u, None)),
    ):
        answer = mesh._query_predecessor(
            PEER, "http://x/mesh/receive", allow_loopback=True, timeout_s=1.0
        )
    assert answer is not None
    assert answer["answer"] == "absent"
    assert answer["standing"] == "standing/1"


# ---------------------------------------------------------------------------
# tool surface — the §A4.3 refusal reaches mesh_send's caller verbatim
# ---------------------------------------------------------------------------


def test_mesh_send_tool_surfaces_budget_refusal(tmp_path: Path) -> None:
    server = _server(tmp_path)
    server.mesh.vault.save(
        PEER,
        MeshIdentity(
            id=PEER,
            name=PEER,
            role="agent",
            description="t",
            url="http://127.0.0.1:9/mesh",
            public_key="",
            allow_loopback=True,
        ),
    )
    server.mesh._query_predecessor = lambda *a, **k: STANDING_ANSWER  # type: ignore[method-assign]
    server.mesh.delivery.send = lambda env, url, **kw: DeliveryResult(delivery_id="d")  # type: ignore[method-assign]

    def call(n: int) -> dict:
        return server._handle(
            {
                "jsonrpc": "2.0",
                "id": n,
                "method": "tools/call",
                "params": {
                    "name": "mesh_send",
                    "arguments": {
                        "agent": PEER,
                        "message": f"finding {n}",
                        "about": ABOUT,
                        "finding": "1",
                    },
                },
            }
        )

    assert call(1)["result"]["isError"] is False
    assert call(2)["result"]["isError"] is False
    third = call(3)
    assert third["result"]["isError"] is True
    out = json.loads(third["result"]["content"][0]["text"])
    assert out["error"] == "finding_budget_exhausted"
    assert out["key"] == "pair-path"
    assert out["path"] == PATH_X
    assert out["count"] == 2
    assert out["nothing_sent"] is True


def test_mesh_send_schema_exposes_standing_args(tmp_path: Path) -> None:
    server = _server(tmp_path)
    tools = {t["name"]: t for t in server._tools()}
    props = tools["mesh_send"]["inputSchema"]["properties"]
    for arg in ("about", "claim", "finding", "finding_budget_reset"):
        assert arg in props
    actions = tools["mesh_health"]["inputSchema"]["properties"]["action"]["enum"]
    assert "clear-finding-budget-failures" in actions
