"""Tests for the closed-thread digest ledger (WO-20261221-3)."""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest
from diploid_agent.runtime.agent_runtime import AgentRuntime
from diploid_agent.transport.http import create_app
from fastapi.testclient import TestClient
from mesh_core import MeshEnvelope, generate_keypair, sign_message
from mesh_core.identity import IdentityVault, MeshIdentity

from diploid_mesh.thread_digest import (
    TERMINAL_BODY_CAP,
    digest_path,
    read_digests,
    record_closed_thread_digest,
)
from tests.test_ingress import FakeEngine, _make_config


@pytest.fixture
def client_runtime(tmp_path: Path):
    config = _make_config(tmp_path)
    config.harness.mesh.vault_path = tmp_path / "mesh-vault"
    config.harness.mesh.private_key_path = tmp_path / "diploid-0.pem"
    runtime = AgentRuntime(config)
    runtime.engine = FakeEngine()
    with TestClient(create_app(config, runtime)) as client:
        yield client, runtime


def _sign_and_send(
    client: TestClient,
    private_pem: str,
    sender: str,
    recipient: str,
    body: str,
    *,
    public_pem: str,
    vault_path: Path,
    reply: str = "yes",
    action: str = "do",
    msg_id: str = "msg-1",
    ref: str | None = None,
):
    sender_dir = vault_path / "mesh" / "agents" / sender
    sender_dir.mkdir(parents=True, exist_ok=True)
    vault = IdentityVault(root=vault_path)
    vault.save(
        sender,
        MeshIdentity(
            id=sender,
            name=sender,
            role="agent",
            description="test",
            url="",
            public_key=public_pem,
        ),
    )

    envelope = MeshEnvelope(
        sender=sender,
        recipient=recipient,
        msg_id=msg_id,
        action=action,
        reply=reply,
        body=body,
        ref=ref,
    )
    text = envelope.build()
    ts = str(time.time())
    body_json = json.dumps({"from": sender, "text": text}, sort_keys=True)
    signed = f"{ts}\n{body_json}".encode()
    signature = sign_message(private_pem, signed)

    headers = {
        "X-Mesh-Timestamp": ts,
        "X-Mesh-Signature": signature,
        "Content-Type": "application/octet-stream",
    }
    return client.post("/mesh/receive", data=body_json.encode(), headers=headers)


def test_terminator_writes_closed_thread_digest(
    client_runtime: tuple[TestClient, object], tmp_path: Path
) -> None:
    client, runtime = client_runtime
    private, public = generate_keypair()
    vault = tmp_path / "mesh-vault"

    first = _sign_and_send(
        client,
        private,
        "hermes-0",
        "diploid-0",
        "topic: review request for the lattice work",
        public_pem=public,
        vault_path=vault,
        msg_id="thread-open-1",
    )
    assert first.status_code == 202, first.text

    second = _sign_and_send(
        client,
        private,
        "hermes-0",
        "diploid-0",
        "verdict: PASS — thread done",
        public_pem=public,
        vault_path=vault,
        reply="end",
        msg_id="thread-end-1",
        ref="thread-open-1",
    )
    assert second.status_code == 202, second.text

    digests = read_digests(runtime.sessions_root, "mesh:hermes-0")
    assert len(digests) == 1
    record = digests[0]
    assert record["kind"] == "thread-closed-digest"
    assert record["schema_version"] == 1
    assert record["closed_by"] == "hermes-0"
    assert record["recipient"] == "diploid-0"
    assert record["terminator_msg_id"] == "thread-end-1"
    assert record["terminator_ref"] == "thread-open-1"
    assert sorted(record["parties"]) == ["diploid-0", "hermes-0"]
    assert "thread-open-1" in record["msg_ids"]
    assert "thread-end-1" in record["msg_ids"]
    assert "lattice work" in record["topic"]["body"]
    assert record["terminal"]["body"] == "verdict: PASS — thread done"
    assert record["terminal"]["truncated"] is False


def test_non_terminator_writes_no_digest(
    client_runtime: tuple[TestClient, object], tmp_path: Path
) -> None:
    client, runtime = client_runtime
    private, public = generate_keypair()
    resp = _sign_and_send(
        client,
        private,
        "hermes-0",
        "diploid-0",
        "ordinary message, no close",
        public_pem=public,
        vault_path=tmp_path / "mesh-vault",
        reply="yes",
        msg_id="plain-1",
    )
    assert resp.status_code == 202, resp.text
    assert not digest_path(runtime.sessions_root, "mesh:hermes-0").exists()


def test_digest_record_is_idempotent_on_terminator(tmp_path: Path) -> None:
    """A retried terminator must not write a second digest line."""
    sessions_root = tmp_path / "sessions"
    envelope = MeshEnvelope(
        sender="hermes-0",
        recipient="diploid-0",
        msg_id="end-dup",
        action="info",
        reply="end",
        body="closing again",
        ref="open-dup",
    )
    first = record_closed_thread_digest(envelope, sessions_root, "mesh:hermes-0")
    assert first is not None
    second = record_closed_thread_digest(envelope, sessions_root, "mesh:hermes-0")
    assert second is None
    assert len(read_digests(sessions_root, "mesh:hermes-0")) == 1


def test_digest_caps_long_bodies(tmp_path: Path) -> None:
    sessions_root = tmp_path / "sessions"
    envelope = MeshEnvelope(
        sender="hermes-0",
        recipient="diploid-0",
        msg_id="end-long",
        action="info",
        reply="end",
        body="x" * (TERMINAL_BODY_CAP + 100),
    )
    record = record_closed_thread_digest(envelope, sessions_root, "mesh:hermes-0")
    assert record is not None
    assert record["terminal"]["truncated"] is True
    assert record["terminal"]["body_chars"] == TERMINAL_BODY_CAP + 100
    assert len(record["terminal"]["body"]) == TERMINAL_BODY_CAP
