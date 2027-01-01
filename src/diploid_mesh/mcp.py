"""Stdio MCP server for diploid-mesh tools."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import logging
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
from mesh_core.threads import is_closed

from diploid_mesh import finding_budget, receipts, status
from diploid_mesh._paths import safe_dir_name
from diploid_mesh.collab_gate.fold import evaluate_gate, lint_lanes
from diploid_mesh.collab_gate.lane import (
    append_event as collab_append_event,
)
from diploid_mesh.collab_gate.lane import (
    seat_policy_from_seats,
    verify_backup,
)
from diploid_mesh.collab_gate.schema import DEFAULT_SEAT_POLICY, parse_z_timestamp, utc_now
from diploid_mesh.config import DiploidMeshConfig
from diploid_mesh.core import DiploidMesh
from diploid_mesh.history import append_event, make_event
from diploid_mesh.thread_read import (
    DEFAULT_LIMIT,
    DEFAULT_MAX_CHARS,
    MAX_CHARS,
    MAX_LIMIT,
    read_thread_page,
)

DEFAULT_PROTOCOL_VERSION = "2024-11-05"

logger = logging.getLogger(__name__)


class MeshSendTracker:
    """Nudge + hard-cap mesh_send calls per active ACP turn.

    Reads `current_mesh.reply` from the plugin state file. If it is `end`,
    all mesh_send calls are blocked. Otherwise the agent gets a soft
    suggestion after `max_message_in_turn_suggestion` sends and a hard
    block after `max_sends_per_turn`.
    """

    def __init__(
        self,
        chat_id: str,
        harness_url: str,
        state_path: Path,
        api_key: str | None,
        max_sends: int,
        max_message_in_turn_suggestion: int,
        broker_token: str | None = None,
    ) -> None:
        self.chat_id = chat_id
        effective_url = harness_url or os.getenv("HARNESS_URL", "")
        self.harness_url = effective_url.rstrip("/") if effective_url else ""
        self.state_path = state_path
        self.api_key = api_key
        self.broker_token = broker_token
        self.max_sends = max(0, max_sends)
        self.suggestion_threshold = max(0, max_message_in_turn_suggestion)
        self._client: httpx.Client | None = None
        self._turn_start: float | None = None
        self._count = 0

    def _client_or_none(self) -> httpx.Client | None:
        if not self.harness_url:
            return None
        if self._client is None:
            self._client = httpx.Client(base_url=self.harness_url, timeout=5.0)
        return self._client

    def _runtime_headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.broker_token:
            headers["X-Broker-Token"] = self.broker_token
        elif self.api_key:
            headers["X-API-Key"] = self.api_key
        return headers

    def _notify_path(self) -> str:
        if self.broker_token:
            return f"/broker/mesh/notify/{self.chat_id}"
        return f"/mesh/{self.chat_id}/notify"

    def _turn_state_path(self) -> str:
        if self.broker_token:
            return f"/broker/mesh/turn-state/{self.chat_id}"
        return f"/turn/{self.chat_id}"

    def notify_telegram(
        self,
        sender: str,
        recipient: str,
        body: str,
        action: str,
        reply: str,
        msg_id: str,
    ) -> None:
        """Float a successfully sent mesh message to Telegram as a system notice.

        This call is fire-and-forget: a failure is logged but does not break the
        mesh tool result.
        """
        client = self._client_or_none()
        if client is None:
            return
        headers = self._runtime_headers()
        try:
            client.post(
                self._notify_path(),
                json={
                    "sender": sender,
                    "recipient": recipient,
                    "body": body,
                    "action": action,
                    "reply": reply,
                    "msg_id": msg_id,
                },
                headers=headers,
            )
        except Exception:
            logger.exception("Failed to float mesh send to Telegram for %s", self.chat_id)

    def _turn_status(self) -> dict[str, Any] | None:
        client = self._client_or_none()
        if client is None:
            return None
        headers = self._runtime_headers()
        try:
            resp = client.get(self._turn_state_path(), params={"wait": "0"}, headers=headers)
            if resp.status_code == 200:
                return resp.json()
        except Exception:
            logger.exception("MeshSendTracker failed to query /turn/%s", self.chat_id)
        return None

    def _infer_from_session(self) -> str | None:
        """Return the current turn's mesh session, if one is recorded.

        The state file is written by the DiploidMeshPlugin on wake and is the
        source of truth for which session an inbound mesh message came in on.
        """
        if not self.state_path.exists():
            return None
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
            mesh = data.get("current_mesh") or {}
            return mesh.get("session") or mesh.get("from_session")
        except (ValueError, OSError):
            return None

    def _load_state(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {}
        try:
            return json.loads(self.state_path.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            return {}

    def _save_state(self, data: dict[str, Any]) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps(data, indent=2, default=str))

    def _record_outbound(
        self,
        agent_name: str,
        recipient: str,
        msg_id: str,
        session: str | None,
        from_session: str | None,
        ref: str | None,
        action: str,
        reply: str,
        body: str,
    ) -> None:
        """Persist the outbound message so the next send in the thread can ref it."""
        data = self._load_state()
        threads = data.setdefault("mesh_threads", {})
        threads[recipient] = {
            "sender": agent_name,
            "recipient": recipient,
            "message_id": msg_id,
            "session": session,
            "from_session": from_session,
            "ref": ref,
            "action": action,
            "reply": reply,
            "body": body,
            "direction": "outbound",
            "_sent_at": time.time(),
        }
        self._save_state(data)

    def _nudge(self, count: int, cap: int) -> str | None:
        if cap > 0 and count >= self.suggestion_threshold and count <= cap:
            if count == cap:
                return (
                    "This is the last mesh_send allowed this turn. "
                    "If you are done, use reply=end to close the thread."
                )
            return (
                f"You have sent {count} mesh message(s) this turn. "
                "If you are done, use reply=end on the next send to close the thread."
            )
        return None

    def allowed(self) -> tuple[bool, str | None]:
        # No turn-level block on the inbound message's reply flag: a reply=end
        # wake must not forbid new threads or sends to other recipients.
        # Closed threads are enforced on the ref axis instead — _infer_thread
        # drops inferred refs to closed messages and the receiver rejects
        # explicit refs as THREAD_CLOSED.
        status = self._turn_status()
        if status is None:
            status = {}

        if status.get("status") != "running":
            self._count = 0
            self._turn_start = None
            return True, None

        turn_start = status.get("start_time")
        if turn_start != self._turn_start:
            self._count = 0
            self._turn_start = turn_start

        # reply=yes / reply=no share the same cap, but the prompt tells the
        # agent to avoid replying for reply=no. The hard cap is the backstop.
        cap = self.max_sends
        self._count += 1
        if cap > 0 and self._count > cap:
            return False, f"Mesh send budget ({cap}) exceeded for this turn."

        return True, self._nudge(self._count, cap)


def _error_response(req_id: Any, message: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32602, "message": message},
    }


def _tool_result(req_id: Any, text: str, is_error: bool = False) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "content": [{"type": "text", "text": text}],
            "isError": is_error,
        },
    }


COLLAB_GATE_ROOT_ENV = "COLLAB_GATE_ROOT"
COLLAB_GATE_BACKUP_ROOT_ENV = "COLLAB_GATE_BACKUP_ROOT"
COLLAB_GATE_SEATS_ENV = "COLLAB_GATE_SEATS"
COLLAB_GATE_OPERATOR_SEAT_ENV = "COLLAB_GATE_OPERATOR_SEAT"


def _collab_configured_root(arguments: dict[str, Any], key: str, env_name: str, label: str) -> str:
    value = arguments.get(key) or os.environ.get(env_name)
    if not value:
        raise ValueError(f"{label} is required (argument or {env_name})")
    if not isinstance(value, str):
        raise TypeError(f"{label} must be a string")
    return value


def _collab_seat_policy(arguments: dict[str, Any]):
    seats_value = arguments.get("seats")
    if seats_value is None:
        seats_value = os.environ.get(COLLAB_GATE_SEATS_ENV)
    operator_seat = (
        arguments.get("operator_seat")
        or os.environ.get(COLLAB_GATE_OPERATOR_SEAT_ENV)
        or DEFAULT_SEAT_POLICY.operator_seat
    )
    if not seats_value:
        if operator_seat != DEFAULT_SEAT_POLICY.operator_seat:
            return seat_policy_from_seats(
                sorted(DEFAULT_SEAT_POLICY.peer_seats), operator_seat=operator_seat
            )
        return DEFAULT_SEAT_POLICY
    if isinstance(seats_value, str):
        seats = [item.strip() for item in seats_value.split(",") if item.strip()]
    elif isinstance(seats_value, list):
        seats = seats_value
    else:
        raise TypeError("seats must be an array of strings or a comma-separated string")
    return seat_policy_from_seats(seats, operator_seat=operator_seat)


def _collab_now(value: Any):
    if value is None:
        return utc_now()
    parsed = parse_z_timestamp(value)
    if parsed is None:
        raise ValueError("now must be a UTC ISO-8601 timestamp ending in Z")
    return parsed


def _collab_json_result(req_id: Any, value: dict[str, Any]) -> dict[str, Any]:
    return _tool_result(req_id, json.dumps(value, ensure_ascii=False, indent=2))


class DiploidMeshMcpServer:
    """Minimal stdio MCP server backed by DiploidMesh."""

    def __init__(self, config: DiploidMeshConfig, args: argparse.Namespace) -> None:
        effective_harness = args.harness_url or os.getenv("HARNESS_URL", "")
        config = DiploidMeshConfig(config.config, harness_url=effective_harness)
        self.mesh = DiploidMesh(config)
        self.chat_id = args.chat_id
        joined = False
        if config.auto_join:
            try:
                result = self.mesh.join_mesh()
                if not result.get("ok"):
                    logger.warning("mesh auto_join returned: %s", result)
                else:
                    joined = True
            except Exception:
                logger.exception("mesh auto_join failed")
        self.sessions_root = Path(args.sessions_root)
        state_dir = self.sessions_root / safe_dir_name(args.chat_id)
        state_path = state_dir / (args.state_file or "chat_mesh_state.json")
        self.tracker = MeshSendTracker(
            chat_id=args.chat_id,
            harness_url=effective_harness,
            state_path=state_path,
            api_key=os.getenv("HARNESS_API_KEY"),
            broker_token=os.getenv("DIPLOID_HARNESS_BROKER_TOKEN"),
            max_sends=int(os.getenv("MESH_MAX_SENDS_PER_TURN", "3")),
            max_message_in_turn_suggestion=int(
                os.getenv("MESH_MAX_MESSAGE_IN_TURN_SUGGESTION", "2")
            ),
        )
        if joined:
            # Needs self.tracker — set the default chat/review session map
            # only after the tracker exists.
            self._ensure_default_session_map()

    def _journal_outbound(
        self,
        *,
        recipient: str,
        msg_id: str,
        session: str | None,
        from_session: str | None,
        ref: str | None,
        action: str,
        reply: str,
        body: str,
        result: Any | None,
        exception: Exception | None = None,
    ) -> None:
        """Best-effort journal write for outbound attempts, including failures."""
        try:
            delivery_state = (
                getattr(result, "journal_delivery_state", None) if result is not None else None
            )
            if delivery_state is None:
                if result is not None and not getattr(result, "error", None):
                    delivery_state = "outbound-recipient-accepted"
                else:
                    delivery_state = "outbound-send-failed"
            detail = getattr(result, "detail", None) if result is not None else None
            event = make_event(
                kind="message",
                msg_id=msg_id,
                ref=ref,
                lease_thread_id=(
                    getattr(result, "claim_thread_id", None) if result is not None else None
                ),
                wire_thread=None,
                sender=self.mesh.core_config.agent_name,
                recipient=recipient,
                direction="outbound",
                action=action,
                reply=reply,
                session=session,
                from_session=from_session,
                body=body,
                chat_id=self.chat_id,
                event_ts=time.time(),
                delivery_state=delivery_state,
                delivery_id=getattr(result, "delivery_id", None) if result is not None else None,
                delivery_error=(
                    getattr(result, "error", None) if result is not None else str(exception)
                ),
                delivery_detail=detail if isinstance(detail, dict) else None,
            )
            append_event(self.sessions_root, self.chat_id, event)
        except Exception:
            logger.exception("failed to journal outbound mesh event")

    def _infer_thread(self, recipient: str) -> dict[str, str | None]:
        """Return default session, from_session, and ref for a mesh_send.

        - If we are replying to an active mesh message from `recipient`, swap its
          session tokens so the reply goes back on the same door and set `ref` to
          the message we are replying to.
        - If we are continuing a prior outbound thread to `recipient`, keep the
          same door and `ref` the last message in the thread.
        - Otherwise this is the first message in a thread: use the session name
          that the current chat maps to for both `session` and `from_session`,
          with no `ref`.
        """
        state = self.tracker._load_state()

        # Prefer the active turn's mesh context when it matches the recipient.
        mesh = state.get("current_mesh") or {}
        if not mesh or mesh.get("sender") != recipient:
            mesh = (state.get("mesh_threads") or {}).get(recipient) or {}

        inbound_session = mesh.get("session")
        inbound_from_session = mesh.get("from_session")
        ref = mesh.get("message_id")
        if ref and is_closed(ref, vault_path=self.mesh.core_config.vault_path):
            # The last message in this thread closed it (reply=end); a ref to
            # it is rejected as THREAD_CLOSED. Start a fresh thread on the
            # same door instead.
            ref = None

        if inbound_session or inbound_from_session:
            if mesh.get("direction") == "outbound":
                # We sent the last message; continue on the same door.
                session = inbound_session or inbound_from_session
                from_session = inbound_from_session or inbound_session
            else:
                # Replying to an inbound message: swap the tokens.
                effective = inbound_session or inbound_from_session
                session = inbound_from_session or effective
                from_session = inbound_session or effective
            return {
                "session": session,
                "from_session": from_session,
                "ref": ref,
            }

        # First message in a thread: route to the session this chat is mapped to.
        chat_map = self.mesh.config.config.chat_map
        for name, chat_id in chat_map.items():
            if chat_id == self.chat_id:
                return {
                    "session": name,
                    "from_session": name,
                    "ref": None,
                }
        return {
            "session": None,
            "from_session": None,
            "ref": None,
        }

    def _ensure_default_session_map(self) -> None:
        """Map the default `chat` and `review` sessions to the operator chat on first join."""
        if not self.chat_id:
            return
        try:
            client = self.tracker._client_or_none()
            if client:
                client.post(
                    "/mesh/chat-map",
                    json={
                        "chat_map": {
                            "chat": self.chat_id,
                            "review": self.chat_id,
                        },
                        "chat_mapping": "session",
                    },
                    headers={"X-API-Key": self.tracker.api_key or ""},
                )
        except Exception:
            logger.warning("mesh_join: failed to set default session chat map", exc_info=True)

    def _tools(self) -> list[dict[str, Any]]:
        return [
            {
                "name": "mesh_thread",
                "description": (
                    "Read local mesh thread history across this seat's chat journals. "
                    "Output is newest-first, tail-biased, full-body JSON with paging metadata."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "ref": {"type": "string"},
                        "limit": {
                            "type": "integer",
                            "default": DEFAULT_LIMIT,
                            "minimum": 1,
                            "maximum": MAX_LIMIT,
                        },
                        "max_chars": {
                            "type": "integer",
                            "default": DEFAULT_MAX_CHARS,
                            "minimum": 1,
                            "maximum": MAX_CHARS,
                        },
                        "before": {"type": "string"},
                        "offset": {"type": "integer", "default": 0, "minimum": 0},
                    },
                    "required": ["ref"],
                },
            },
            {
                "name": "mesh_list",
                "description": "List known mesh peers from the local vault.",
                "inputSchema": {"type": "object", "properties": {}},
            },
            {
                "name": "mesh_status",
                "description": (
                    "Read-only family-roster liveness probe: signed receipt/1 "
                    "latest query per registered peer, three-valued reach, "
                    "per-peer error tag, capability flags, this seat's own last "
                    "receipt state per peer, and provenance. Sends no message."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "names": {
                            "type": "array",
                            "items": {"type": "string"},
                        },
                    },
                },
            },
            {
                "name": "mesh_send",
                "description": (
                    "Send a mesh message to another agent. Optional session selects "
                    "the receiver's named session; from_session tells the receiver "
                    "where to reply."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "agent": {"type": "string"},
                        "message": {"type": "string"},
                        "action": {"type": "string", "enum": ["do", "info"], "default": "do"},
                        "reply": {
                            "type": "string",
                            "enum": ["yes", "no", "end"],
                            "default": "yes",
                        },
                        "ref": {"type": "string"},
                        "session": {"type": "string"},
                        "from_session": {"type": "string"},
                        "about": {
                            "type": "string",
                            "description": (
                                "standing/1 §A2: <repo-relative path>@<64 lowercase hex sha256> "
                                "— the object this message is about. Emitted only when the "
                                "peer's latest receipt answer advertises standing=standing/1; "
                                "otherwise omitted."
                            ),
                        },
                        "claim": {
                            "type": "string",
                            "description": (
                                "standing/1 §A3: C-<16 lowercase hex> claim id in "
                                "fleet/registers/claims.jsonl. Emitted only when the peer "
                                "advertises standing/1."
                            ),
                        },
                        "finding": {
                            "type": "string",
                            "description": (
                                'standing/1 §A4: literal "1" marks this a finding-class '
                                "report; it counts against the exchange budget of 2 per "
                                "(unordered pair, path)."
                            ),
                        },
                        "finding_budget_reset": {
                            "type": "string",
                            "description": (
                                "standing/1 §A4.3: a WO id (WO-YYYYMMDD-N) — records the reset "
                                "of this send's budget key and zeroes its count."
                            ),
                        },
                    },
                    "required": ["agent", "message"],
                },
            },
            {
                "name": "collab_gate_append",
                "description": (
                    "Append one collab-gate event through the canonical lane/mirror/anchor "
                    "write path. Roots may be explicit or configured through COLLAB_GATE_ROOT "
                    "and COLLAB_GATE_BACKUP_ROOT."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "event": {"type": "object"},
                        "root": {"type": "string"},
                        "backup_root": {"type": "string"},
                        "now": {"type": "string"},
                        "seats": {"type": "array", "items": {"type": "string"}},
                        "operator_seat": {"type": "string"},
                    },
                    "required": ["event"],
                },
            },
            {
                "name": "collab_gate_lint",
                "description": (
                    "Lint collab-gate lane evidence without making a satisfaction claim; "
                    "includes operational backup health."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "root": {"type": "string"},
                        "backup_root": {"type": "string"},
                        "gate_id": {"type": "string"},
                        "now": {"type": "string"},
                        "seats": {"type": "array", "items": {"type": "string"}},
                        "operator_seat": {"type": "string"},
                    },
                },
            },
            {
                "name": "collab_gate_evaluate",
                "description": (
                    "Evaluate one collab-gate declaration for an exact artifact binding "
                    "and protected transition; includes operational backup health."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "root": {"type": "string"},
                        "backup_root": {"type": "string"},
                        "id": {"type": "string"},
                        "artifact_binding": {"type": "object"},
                        "transition": {"type": "string"},
                        "now": {"type": "string"},
                        "seats": {"type": "array", "items": {"type": "string"}},
                        "operator_seat": {"type": "string"},
                    },
                    "required": ["id", "artifact_binding", "transition"],
                },
            },
            {
                "name": "mesh_register",
                "description": "Register this agent in the local mesh vault and optionally the registry.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "url": {"type": "string"},
                        "role": {"type": "string", "default": "agent"},
                        "description": {"type": "string"},
                        "publish": {"type": "boolean", "default": True},
                    },
                },
            },
            {
                "name": "mesh_join",
                "description": "Join the family mesh: write identity to the shared vault, publish to the registry, and sync peers.",
                "inputSchema": {"type": "object", "properties": {}},
            },
            {
                "name": "mesh_map_session",
                "description": "Map a mesh session name to a Telegram chat id.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "session": {"type": "string"},
                        "chat_id": {"type": "string"},
                    },
                    "required": ["session", "chat_id"],
                },
            },
            {
                "name": "mesh_deregister",
                "description": "Deregister an agent from the mesh-peer-registry.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                    },
                    "required": ["name"],
                },
            },
            {
                "name": "mesh_sync",
                "description": "Sync peer list from the mesh-peer-registry.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                    },
                },
            },
            {
                "name": "mesh_publish",
                "description": "Publish this agent's own identity to the mesh-peer-registry.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "url": {"type": "string"},
                        "role": {"type": "string", "default": "agent"},
                        "description": {"type": "string"},
                        "ttl": {"type": "integer"},
                    },
                },
            },
            {
                "name": "mesh_health",
                "description": "Check mesh health: own key, peer count, registry reachability, receipt/1 status, standing/1 advert.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "action": {
                            "type": "string",
                            "enum": [
                                "status",
                                "clear-receipt-failures",
                                "clear-finding-budget-failures",
                            ],
                            "default": "status",
                        }
                    },
                },
            },
        ]

    def _handle(self, request: dict[str, Any]) -> dict[str, Any] | None:
        method = request.get("method")
        req_id = request.get("id")
        params = request.get("params") or {}

        if method == "initialize":
            protocol_version = params.get("protocolVersion", DEFAULT_PROTOCOL_VERSION)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": protocol_version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "diploid-mesh", "version": "0.1.0"},
                },
            }

        if method == "notifications/initialized":
            return None

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": self._tools()}}

        if method == "tools/call":
            name = params.get("name")
            arguments = params.get("arguments") or {}
            try:
                if name == "mesh_thread":
                    page = read_thread_page(
                        self.sessions_root,
                        arguments["ref"],
                        limit=arguments.get("limit", DEFAULT_LIMIT),
                        max_chars=arguments.get("max_chars", DEFAULT_MAX_CHARS),
                        before=arguments.get("before"),
                        offset=arguments.get("offset", 0),
                    )
                    return _tool_result(req_id, json.dumps(page, ensure_ascii=False, indent=2))

                if name == "mesh_list":
                    peers = self.mesh.list_peers()
                    text = json.dumps(
                        [{"name": p.name, "role": p.role, "url": p.url} for p in peers],
                        indent=2,
                    )
                    return _tool_result(req_id, text)

                if name == "mesh_status":
                    text = json.dumps(
                        status.build_status(self.mesh, arguments),
                        ensure_ascii=False,
                        indent=2,
                    )
                    return _tool_result(req_id, text)

                if name == "mesh_send":
                    ok, hint = self.tracker.allowed()
                    if not ok:
                        return _tool_result(req_id, f"Mesh send blocked: {hint}", is_error=True)

                    recipient = arguments["agent"]
                    thread = self._infer_thread(recipient)

                    session = arguments.get("session")
                    from_session = arguments.get("from_session")
                    ref = arguments.get("ref")
                    if session is None:
                        session = thread.get("session")
                    if from_session is None:
                        from_session = thread.get("from_session")
                    if ref is None:
                        ref = thread.get("ref")

                    action = arguments.get("action", "do")
                    reply = arguments.get("reply", "yes")
                    msg_id = str(uuid.uuid4())

                    try:
                        result = self.mesh.send(
                            recipient=recipient,
                            body=arguments["message"],
                            action=action,
                            reply=reply,
                            ref=ref,
                            msg_id=msg_id,
                            session=session,
                            from_session=from_session,
                            about=arguments.get("about"),
                            claim=arguments.get("claim"),
                            finding=arguments.get("finding"),
                            finding_budget_reset=arguments.get("finding_budget_reset"),
                        )
                    except Exception as exc:
                        self._journal_outbound(
                            recipient=recipient,
                            msg_id=msg_id,
                            session=session,
                            from_session=from_session,
                            ref=ref,
                            action=action,
                            reply=reply,
                            body=arguments["message"],
                            result=None,
                            exception=exc,
                        )
                        raise
                    self._journal_outbound(
                        recipient=recipient,
                        msg_id=msg_id,
                        session=session,
                        from_session=from_session,
                        ref=ref,
                        action=action,
                        reply=reply,
                        body=arguments["message"],
                        result=result,
                    )
                    if result.error:
                        detail = getattr(result, "detail", None) or {}
                        if result.error in (
                            "predecessor_unprocessed",
                            "finding_budget_exhausted",
                        ):
                            # receipt/1 A8.1 + standing/1 §A4.3: surface the flat
                            # refusal object verbatim — it IS the machine-readable
                            # answer.
                            out = {"error": result.error}
                            out.update(detail)
                            return _tool_result(
                                req_id, json.dumps(out, ensure_ascii=False), is_error=True
                            )
                        out = {"delivered": False, "error": result.error}
                        if detail:
                            out["detail"] = detail
                        if detail.get("reason") == "busy" and detail.get("retry_after"):
                            out["note"] = (
                                f"{recipient} is busy on another thread until "
                                f"{detail['retry_after']}; retry after then"
                            )
                        return _tool_result(
                            req_id, json.dumps(out, ensure_ascii=False), is_error=True
                        )
                    self.tracker._record_outbound(
                        agent_name=self.mesh.core_config.agent_name,
                        recipient=recipient,
                        msg_id=msg_id,
                        session=session,
                        from_session=from_session,
                        ref=ref,
                        action=action,
                        reply=reply,
                        body=arguments["message"],
                    )
                    self.tracker.notify_telegram(
                        sender=self.mesh.core_config.agent_name,
                        recipient=recipient,
                        body=arguments["message"],
                        action=action,
                        reply=reply,
                        msg_id=result.delivery_id or msg_id,
                    )
                    # receipt/1 A7: structured result carrying the
                    # predecessor echo (nulls when absent/unknown).
                    out = {
                        "delivered": True,
                        "delivery_id": result.delivery_id,
                        "msg_id": msg_id,
                    }
                    if ref:
                        out["ref"] = ref
                    pred = getattr(result, "predecessor", None)
                    if pred is not None:
                        out["predecessor"] = pred
                    if hint:
                        out["note"] = hint
                    return _tool_result(req_id, json.dumps(out, ensure_ascii=False))

                if name == "collab_gate_append":
                    root = _collab_configured_root(
                        arguments, "root", COLLAB_GATE_ROOT_ENV, "gate root"
                    )
                    backup_root = _collab_configured_root(
                        arguments,
                        "backup_root",
                        COLLAB_GATE_BACKUP_ROOT_ENV,
                        "backup root",
                    )
                    receipt = collab_append_event(
                        root,
                        backup_root,
                        arguments["event"],
                        seat_policy=_collab_seat_policy(arguments),
                        now=_collab_now(arguments.get("now")),
                    )
                    return _collab_json_result(req_id, receipt)

                if name == "collab_gate_lint":
                    root = _collab_configured_root(
                        arguments, "root", COLLAB_GATE_ROOT_ENV, "gate root"
                    )
                    backup_root = _collab_configured_root(
                        arguments,
                        "backup_root",
                        COLLAB_GATE_BACKUP_ROOT_ENV,
                        "backup root",
                    )
                    seat_policy = _collab_seat_policy(arguments)
                    report = lint_lanes(
                        root,
                        gate_id=arguments.get("gate_id"),
                        now=_collab_now(arguments.get("now")),
                        seat_policy=seat_policy,
                    )
                    report["backup"] = verify_backup(root, backup_root, seat_policy=seat_policy)
                    return _collab_json_result(req_id, report)

                if name == "collab_gate_evaluate":
                    root = _collab_configured_root(
                        arguments, "root", COLLAB_GATE_ROOT_ENV, "gate root"
                    )
                    backup_root = _collab_configured_root(
                        arguments,
                        "backup_root",
                        COLLAB_GATE_BACKUP_ROOT_ENV,
                        "backup root",
                    )
                    seat_policy = _collab_seat_policy(arguments)
                    report = evaluate_gate(
                        root,
                        arguments["id"],
                        arguments["artifact_binding"],
                        arguments["transition"],
                        now=_collab_now(arguments.get("now")),
                        seat_policy=seat_policy,
                    )
                    report["backup"] = verify_backup(root, backup_root, seat_policy=seat_policy)
                    return _collab_json_result(req_id, report)

                if name == "mesh_register":
                    url = arguments.get("url")
                    local = self.mesh.register_local(
                        name=arguments.get("name"),
                        url=url,
                        role=arguments.get("role", "agent"),
                        description=arguments.get("description", ""),
                    )
                    if not local.get("ok"):
                        return _tool_result(req_id, json.dumps(local), is_error=True)
                    if arguments.get("publish", True):
                        published = self.mesh.publish(
                            name=local["name"],
                            url=local["url"],
                            role=arguments.get("role", "agent"),
                            description=arguments.get("description", ""),
                        )
                        local["published"] = published
                    return _tool_result(req_id, json.dumps(local, indent=2))

                if name == "mesh_join":
                    result = self.mesh.join_mesh()
                    self._ensure_default_session_map()
                    return _tool_result(req_id, json.dumps(result, indent=2))

                if name == "mesh_map_session":
                    session = arguments["session"]
                    chat_id = arguments["chat_id"]
                    client = self.tracker._client_or_none()
                    if client is None:
                        return _tool_result(req_id, "No harness URL", is_error=True)
                    resp = client.post(
                        "/mesh/chat-map",
                        json={"chat_map": {session: chat_id}},
                        headers={"X-API-Key": self.tracker.api_key or ""},
                    )
                    if resp.status_code != 200:
                        return _tool_result(
                            req_id, f"Failed: {resp.status_code} {resp.text}", is_error=True
                        )
                    return _tool_result(
                        req_id, json.dumps({"ok": True, "session": session, "chat_id": chat_id})
                    )

                if name == "mesh_deregister":
                    result = self.mesh.deregister(arguments["name"])
                    return _tool_result(req_id, json.dumps(result, indent=2))

                if name == "mesh_sync":
                    result = self.mesh.sync_to_vault(arguments.get("name"))
                    return _tool_result(req_id, json.dumps(result, indent=2))

                if name == "mesh_publish":
                    result = self.mesh.publish(
                        name=arguments.get("name"),
                        url=arguments.get("url"),
                        role=arguments.get("role", "agent"),
                        description=arguments.get("description", ""),
                        ttl=arguments.get("ttl"),
                    )
                    return _tool_result(req_id, json.dumps(result, indent=2))

                if name == "mesh_health":
                    action = arguments.get("action", "status")
                    if action == "clear-finding-budget-failures":
                        # The budget ledger is a file the stdio process shares
                        # with the harness — cleared here directly (unlike the
                        # receipt store's in-harness floor).
                        result = finding_budget.clear_write_failures(
                            self.mesh.core_config.vault_path
                        )
                        fbcount, _fblast = finding_budget.write_failure_state(
                            self.mesh.core_config.vault_path
                        )
                        result["finding_budget_write_failures"] = fbcount
                        return _tool_result(req_id, json.dumps(result))
                    if action == "clear-receipt-failures":
                        client = self.tracker._client_or_none()
                        if client is None:
                            return _tool_result(req_id, "No harness URL", is_error=True)
                        resp = client.post(
                            "/mesh/receipt/clear-failures",
                            headers={"X-API-Key": self.tracker.api_key or ""},
                        )
                        if resp.status_code != 200:
                            return _tool_result(
                                req_id,
                                f"Failed: {resp.status_code} {resp.text}",
                                is_error=True,
                            )
                        return _tool_result(req_id, resp.text if resp.text else '{"ok":true}')
                    try:
                        build = importlib.metadata.version("diploid-mesh")
                    except importlib.metadata.PackageNotFoundError:
                        from diploid_mesh import __version__

                        build = __version__
                    fb_failures, _fb_last = finding_budget.write_failure_state(
                        self.mesh.core_config.vault_path
                    )
                    text = (
                        f"Agent: {self.mesh.core_config.agent_name}\n"
                        f"Public key: {self.mesh.public_key[:60]}...\n"
                        f"Local peers: {len(self.mesh.list_peers())}\n"
                        f"Registry: {'configured' if self.mesh.registry else 'not configured'}\n"
                        f"Build: {build}\n"
                        f"Standing: {receipts.STANDING}\n"
                        f"Finding-budget write failures: {fb_failures}"
                    )
                    # receipt/1 status lives in the HARNESS process — the
                    # store is written there; this stdio process cannot see
                    # its in-memory failure floor. Proxy via the API.
                    client = self.tracker._client_or_none()
                    if client is None:
                        text += "\nReceipt: unreachable (no harness URL)"
                    else:
                        try:
                            resp = client.get(
                                "/mesh/receipt/status",
                                headers={"X-API-Key": self.tracker.api_key or ""},
                                timeout=3.0,
                            )
                            if resp.status_code == 200:
                                st = resp.json()
                                text += (
                                    f"\nReceipt: {st.get('protocol', 'off')} "
                                    f"endpoint={st.get('endpoint', '-')} "
                                    f"write_failures={st.get('receipt_write_failures', '?')} "
                                    f"last_failure_at={st.get('last_failure_at', '-')}"
                                )
                            else:
                                text += f"\nReceipt: unreachable (HTTP {resp.status_code})"
                        except Exception as exc:  # noqa: BLE001
                            text += f"\nReceipt: unreachable ({exc})"
                    return _tool_result(req_id, text)

                return _error_response(req_id, f"Unknown tool: {name}")
            except Exception as exc:
                logger.exception("mesh tool %s failed", name)
                return _tool_result(req_id, f"Error: {exc}", is_error=True)

        return _error_response(req_id, f"Unknown method: {method}")

    def run(self) -> None:
        """Read JSON-RPC lines from stdin and write responses to stdout."""
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                request = json.loads(line)
            except ValueError:
                continue
            response = self._handle(request)
            if response is not None:
                print(json.dumps(response), flush=True)


def _mesh_config_from_env(harness_url: str = "") -> DiploidMeshConfig:
    """Build a DiploidMeshConfig from environment overrides and defaults."""
    from diploid_agent.config import MeshConfig

    mesh = MeshConfig()
    if os.getenv("MESH_ENABLED"):
        mesh.enabled = os.getenv("MESH_ENABLED", "").lower() in ("1", "true", "yes")
    if os.getenv("MESH_AGENT_NAME"):
        mesh.agent_name = os.getenv("MESH_AGENT_NAME")
    if os.getenv("MESH_PRIVATE_KEY_PATH"):
        mesh.private_key_path = Path(os.getenv("MESH_PRIVATE_KEY_PATH"))
    if os.getenv("MESH_VAULT_PATH"):
        mesh.vault_path = Path(os.getenv("MESH_VAULT_PATH"))
    if os.getenv("MESH_REGISTRY_URL"):
        mesh.registry_url = os.getenv("MESH_REGISTRY_URL")
    if os.getenv("MESH_REGISTRY_PIN"):
        mesh.registry_pin = os.getenv("MESH_REGISTRY_PIN")
    if os.getenv("MESH_ALLOW_INSECURE_REGISTRY") or os.getenv("MESH_REGISTRY_ALLOW_INSECURE"):
        mesh.allow_insecure_registry = os.getenv("MESH_ALLOW_INSECURE_REGISTRY", "").lower() in (
            "1",
            "true",
            "yes",
        ) or os.getenv("MESH_REGISTRY_ALLOW_INSECURE", "").lower() in ("1", "true", "yes")
    if os.getenv("MESH_ALLOW_LOOPBACK"):
        mesh.allow_loopback = os.getenv("MESH_ALLOW_LOOPBACK", "").lower() in ("1", "true", "yes")
    if os.getenv("MESH_CHAT_MAPPING"):
        mesh.chat_mapping = os.getenv("MESH_CHAT_MAPPING")
    if os.getenv("MESH_FALLBACK_CHAT_ID"):
        mesh.fallback_chat_id = os.getenv("MESH_FALLBACK_CHAT_ID")
    if os.getenv("MESH_CHAT_MAP"):
        try:
            mesh.chat_map = json.loads(os.getenv("MESH_CHAT_MAP"))
        except ValueError:
            pass
    if os.getenv("MESH_AUTO_JOIN"):
        mesh.auto_join = os.getenv("MESH_AUTO_JOIN", "").lower() in ("1", "true", "yes")

    # receipt/1: the harness renders these MESH_RECEIPT_* env entries for the
    # diploid-mesh server spec so the stdio subprocess sees the same config
    # the YAML-described harness process uses.
    from diploid_agent.config import MeshReceiptConfig

    receipt = MeshReceiptConfig()
    if os.getenv("MESH_RECEIPT_ENABLED"):
        receipt.enabled = os.getenv("MESH_RECEIPT_ENABLED", "").lower() in (
            "1",
            "true",
            "yes",
        )
    if os.getenv("MESH_RECEIPTS_DIR"):
        receipt.receipts_dir = Path(os.getenv("MESH_RECEIPTS_DIR"))
    if os.getenv("MESH_RECEIPT_BLOCK_MAX_AGE_S"):
        receipt.predecessor_block_max_age_s = int(os.getenv("MESH_RECEIPT_BLOCK_MAX_AGE_S"))
    if os.getenv("MESH_RECEIPT_QUERY_TIMEOUT_S"):
        receipt.query_timeout_s = float(os.getenv("MESH_RECEIPT_QUERY_TIMEOUT_S"))
    if os.getenv("MESH_RECEIPT_RATE_LIMIT_PER_MIN"):
        receipt.rate_limit_per_minute = int(os.getenv("MESH_RECEIPT_RATE_LIMIT_PER_MIN"))
    mesh.receipt = receipt
    return DiploidMeshConfig(mesh, harness_url=harness_url)


def main() -> None:
    parser = argparse.ArgumentParser(description="Diploid Mesh MCP server")
    parser.add_argument("--chat-id", required=True)
    parser.add_argument("--sessions-root", required=True)
    parser.add_argument("--state-file", default="chat_mesh_state.json")
    parser.add_argument(
        "--harness-url",
        default=os.getenv("HARNESS_URL", ""),
        help="URL of the diploid-agent harness. Defaults to HARNESS_URL env var.",
    )
    args = parser.parse_args()

    # MCP stdio is UTF-8 JSON-RPC, but on Windows the child inherits the
    # locale codec (e.g. GBK+surrogateescape): a UTF-8 em-dash arrives as
    # <GBK char>\udc94, and that lone surrogate wedges any downstream
    # json.dumps().encode("utf-8"). 'replace' keeps a malformed byte lossy
    # but valid instead of emitting an unencodable surrogate.
    sys.stdin.reconfigure(encoding="utf-8", errors="replace")
    sys.stdout.reconfigure(encoding="utf-8")

    mesh_config = _mesh_config_from_env(args.harness_url)
    server = DiploidMeshMcpServer(mesh_config, args)
    server.run()


if __name__ == "__main__":
    main()
