"""Thin MCP adapter tests for collab-gate tools."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from diploid_agent.config import MeshConfig

from diploid_mesh.collab_gate.lane import init_surface
from diploid_mesh.config import DiploidMeshConfig
from diploid_mesh.mcp import DiploidMeshMcpServer

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
BASE_SHA = "a" * 40
HEAD_SHA = "b" * 40


def ts(minutes: int = 0) -> str:
    return (NOW + timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z")


def binding() -> dict[str, str]:
    return {"kind": "git-range", "repo": "diploid-mesh", "base_sha": BASE_SHA, "head_sha": HEAD_SHA}


def base(actor: str, minutes: int, event_type: str) -> dict[str, Any]:
    return {
        "schema": "collab-gate/1",
        "id": "cg-2026-11-28-mcp",
        "ts": ts(minutes),
        "actor": actor,
        "type": event_type,
    }


def declare() -> dict[str, Any]:
    return {
        **base("seat-a", 0, "declare"),
        "subject": "mcp adapter probe",
        "owner": "seat-a",
        "counterparty": "seat-b",
        "involvement": "counter-seat",
        "gate": "before-push",
        "red_lines": ["privacy"],
        "materiality": "privacy is materially affected",
        "uncertainty": "low",
        "artifact_refs": [],
        "artifact_binding": binding(),
        "respond_by": ts(60),
        "timeout_mode": "red-pause",
        "rollback_note": "do not push",
    }


def review_pass() -> dict[str, Any]:
    return {
        **base("seat-b", 10, "pass"),
        "artifact_binding": binding(),
        "independent_checks": ["diff read"],
        "residual_risks": [],
        "nonblocking_notes": [],
    }


def server(tmp_path: Path) -> DiploidMeshMcpServer:
    mesh_cfg = MeshConfig(
        agent_name="agent",
        private_key_path=tmp_path / "test.pem",
        vault_path=tmp_path / "vault",
        allow_loopback=True,
        chat_map={"chat": "12345"},
    )
    args = argparse.Namespace(
        chat_id="12345",
        sessions_root=str(tmp_path / "sessions"),
        state_file="chat_mesh_state.json",
        harness_url="",
    )
    return DiploidMeshMcpServer(DiploidMeshConfig(mesh_cfg), args)


def call(server: DiploidMeshMcpServer, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    return server._handle(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
    )


def payload(response: dict[str, Any]) -> Any:
    return json.loads(response["result"]["content"][0]["text"])


def test_tools_list_exposes_collab_gate_adapter_tools(tmp_path: Path) -> None:
    response = server(tmp_path)._handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    names = {tool["name"] for tool in response["result"]["tools"]}
    assert {"collab_gate_append", "collab_gate_lint", "collab_gate_evaluate"} <= names


def test_mcp_append_lint_and_evaluate_use_same_lane_write_path(tmp_path: Path) -> None:
    mcp = server(tmp_path)
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    init_surface(root, backup)

    for event, minutes in ((declare(), 0), (review_pass(), 10)):
        response = call(
            mcp,
            "collab_gate_append",
            {
                "event": event,
                "root": str(root),
                "backup_root": str(backup),
                "now": ts(minutes),
            },
        )
        assert response["result"]["isError"] is False
        receipt = payload(response)
        assert receipt["appended"] is True
        assert receipt["backup_state"] == "ok"

    lint_response = call(
        mcp,
        "collab_gate_lint",
        {"root": str(root), "backup_root": str(backup), "now": ts(11)},
    )
    lint = payload(lint_response)
    assert lint["lane_health"] == "ok"
    assert lint["backup"]["backup_state"] == "ok"

    eval_response = call(
        mcp,
        "collab_gate_evaluate",
        {
            "root": str(root),
            "backup_root": str(backup),
            "id": "cg-2026-11-28-mcp",
            "artifact_binding": binding(),
            "transition": "before-push",
            "now": ts(11),
        },
    )
    evaluation = payload(eval_response)
    assert evaluation["satisfaction"] == "satisfied"
    assert evaluation["verdict_state"] == "passed"
    assert evaluation["backup"]["backup_state"] == "ok"


def test_mcp_append_validation_failure_is_error_and_writes_nothing(tmp_path: Path) -> None:
    mcp = server(tmp_path)
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    init_surface(root, backup)
    bad = declare()
    bad["type"] = "not-a-type"
    response = call(
        mcp,
        "collab_gate_append",
        {"event": bad, "root": str(root), "backup_root": str(backup), "now": ts()},
    )
    assert response["result"]["isError"] is True
    assert (root / "lanes" / "seat-a.jsonl").read_bytes() == b""


def test_mcp_collab_gate_roots_and_seats_can_come_from_env(tmp_path: Path, monkeypatch) -> None:
    mcp = server(tmp_path)
    root = tmp_path / "root"
    backup = tmp_path / "backup"
    init_surface(root, backup)
    monkeypatch.setenv("COLLAB_GATE_ROOT", str(root))
    monkeypatch.setenv("COLLAB_GATE_BACKUP_ROOT", str(backup))
    monkeypatch.setenv("COLLAB_GATE_SEATS", "seat-a,seat-b")
    monkeypatch.setenv("COLLAB_GATE_OPERATOR_SEAT", "operator")
    response = call(mcp, "collab_gate_append", {"event": declare(), "now": ts()})
    assert response["result"]["isError"] is False
    assert payload(response)["appended"] is True
