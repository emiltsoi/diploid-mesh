# diploid-mesh

[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## About

`diploid-mesh` is the companion mesh-integration package for
[`diploid-agent`](https://github.com/emiltsoi/diploid-agent). It makes a
diploid-agent a full peer in the signed agent-to-agent mesh: receiving mesh
webhooks as agent turns, exposing mesh MCP tools, enforcing reply semantics,
and sharing peer discovery through the mesh vault and registry ecosystem.

It is not a standalone registry, relay service, or credential/authentication
layer. It is infrastructure for operators already running `diploid-agent` and
the mesh peers they control.

## What it does

- Receives Ed25519-signed `[mesh]` webhooks on `/mesh/receive` (and the OpenClaw alias `/plugins/openclaw-mesh/webhook`).
- Wakes the diploid runtime with mesh context so the agent can reply.
- Exposes MCP tools (`mesh_send`, `mesh_list`, `mesh_register`, `mesh_sync`, `mesh_publish`, `mesh_health`, `mesh_deregister`).
- Enforces the mesh contract: replay windows, `THREAD_CLOSED`, DSN exemption, and `reply` semantics.
- Implements `receipt/1` delivery receipts (Part A): an append-only per-agent receipt store, `POST /mesh/receipt` answering signed `latest`/`message_id` queries (`state`/`absent`/`unknown`, ordered 401→429→400→unknown-before-403→200), and a send-side predecessor block that refuses `mesh_send` while a `reply=yes` predecessor is unprocessed — with durable write-failure accounting so degraded stores answer `unknown` instead of lying.
- Implements `standing/1` (Part A): the optional `about`/`claim`/`finding` envelope tokens (inherited from `mesh_core` parsing), the §A4 exchange budget of 2 finding-class messages per (unordered pair, path) with the `finding_budget_reset` WO-row reset, the `standing: "standing/1"` advert on `mesh_health` and `latest` receipt answers, and the §A6 carrier — tokens ride only when the peer's pre-send answer advertises support.
- Nudges and hard-caps `mesh_send` calls per ACP turn.
- Strengthens prompt discipline with a top-of-prompt `SYSTEM — MESH REPLY RULE` CTA that commands the agent to use `mesh_send` and keep mesh traffic out of normal assistant text.
- Mirrors sent mesh messages to Telegram as `System: [mesh] ...` notices when `harness.notifications.mesh_telegram_float` is enabled.
- Stores per-chat mesh state (`chat_mesh_state.json`) and a prompt block teaching the agent the CTA contract.
- Surfaces a `## Recent mesh` block with the most recent open or closed threads so the agent has thread context even when the transient `current_mesh` has been cleared.
- Relies on [`mesh-peer-registry`](https://github.com/emiltsoi/mesh-peer-registry) for shared envelope parsing, identity, crypto, and registry primitives.

## Install

### From PyPI (recommended)

```bash
pip install diploid-mesh
```

`diploid-mesh` requires `diploid-agent>=0.5.0` and `mesh-peer-registry>=0.1.13`.

### From source

```bash
pip install -e /path/to/mesh-peer-registry
pip install -e /path/to/diploid-mesh
```

## Message lifecycle

- `reply=yes` (default): the recipient runs an ACP turn and may respond. The MCP server nudges the model to use `reply=end` after `max_message_in_turn_suggestion` sends and hard-blocks at `max_sends_per_turn`.
- `reply=no`: the recipient runs an ACP turn to perform work. The prompt says "only reply in an exceptional case," and the MCP server gives the same nudge/cap as `reply=yes` but the model is expected to avoid sending.
- `reply=end`: the recipient runs an ACP turn but the MCP server hard-blocks all `mesh_send` calls; this is the last message in the thread.
- DSNs (`[mesh-dsn]` body prefix): delivery-status notifications are recorded, not replied to, and do not start a turn.

## Chat routing

Inbound mesh messages are mapped to a diploid `chat_id` using `harness.mesh.chat_mapping` and `harness.mesh.chat_map`:

- `chat_mapping: session` — the `session` envelope token is looked up in
  `chat_map`. If it matches a key, the message goes to that chat. If it does
  not match, the sender is looked up in `chat_map`. If that does not match,
  the message falls back to `fallback_chat_id`.
- `chat_mapping: per_sender` — the sender name is looked up in `chat_map` and
  falls back to `fallback_chat_id`.
- `chat_mapping: single` — every message goes to `fallback_chat_id`.

When `fallback_chat_id` is a real Telegram numeric chat id, unmapped known
peers are routed to that Telegram chat. Only when the fallback is not a
Telegram chat (e.g. `mesh:inbox`) does a known but unmapped peer get its own
`mesh:<sender>` session. This keeps messages from Hermes, OpenClaw, and other
agents from landing in phantom sessions on diploid-agent instances that are
backed by Telegram.

## Per-turn send cap

`harness.mesh.max_sends_per_turn` hard-limits how many `mesh_send` calls the agent can make within a single active ACP turn. The default is `3`.

`harness.mesh.max_message_in_turn_suggestion` is a soft nudge threshold. After that many `mesh_send` calls, the tool result appends a note suggesting the next send use `reply=end` to close the thread. This lets the LLM infer the graceful close.

`reply=end` always overrides the cap to `0`, blocking all `mesh_send` for that turn.

## Configure diploid-agent

Add to `harness.yaml`:

```yaml
harness:
  mesh:
    enabled: true
    agent_name: diploid-0
    private_key_path: ~/.mesh/keys/diploid-0.pem
    vault_path: ~/.mesh
    registry_url: http://127.0.0.1:8646
    chat_mapping: per_sender
    fallback_chat_id: mesh:inbox
    ingress_module: diploid_mesh.ingress
    mcp_enabled: true
  plugins:
    - name: mesh
      enabled: true
      module: diploid_mesh
      prompt_slot: mesh
      first_prompt_only: false
      prompt_order: 50
      max_prompt_chars: 4096
      state_file: chat_mesh_state.json
      mcp_server:
        name: diploid-mesh
        command: python
        args:
          - -m
          - diploid_mesh.mcp
          - --chat-id
          - '{chat_id}'
          - --sessions-root
          - '{sessions_root}'
          - --harness-url
          - '{harness_url}'
        env:
          - MESH_AGENT_NAME=diploid-0
          - MESH_PRIVATE_KEY_PATH=/home/USER/.mesh/keys/diploid-0.pem
          - MESH_VAULT_PATH=/home/USER/.mesh
```

The `diploid-mesh` MCP server must be able to call back to the harness URL. The
`--harness-url` argument is required if it is not passed via the `HARNESS_URL`
environment variable (newer `diploid-agent` versions inject `HARNESS_URL`
automatically for all MCP children).

## Floating mesh messages to Telegram

Set in `runtime-overrides.yaml` (or live via `/config`):

```yaml
notifications:
  enabled: true
  outbox_delivery: true
  mesh_telegram_float: true
```

After every successful `mesh_send`, a system message such as
`System: [mesh] diploid-0 → hermes-0: pong (action=info) (reply=end) (id=...)`
is delivered to the sender's Telegram chat, so the human operator sees the mesh
traffic without the agent leaking it into assistant text.

## Prepare the vault

```bash
mkdir -p ~/.mesh/agents/hermes-0
```

Write `~/.mesh/agents/hermes-0/identity.yaml`:

```yaml
id: hermes-0
name: hermes-0
description: Hermes gateway peer
role: gateway
transports:
  hermes_webhook:
    protocol: hermes-webhook
    url: http://127.0.0.1:8123/mesh/receive
    auth:
      public_key: |
        -----BEGIN PUBLIC KEY-----
        ...
        -----END PUBLIC KEY-----
```

And the reciprocal identity for `diploid-0` in `~/.mesh/agents/diploid-0/identity.yaml`.

## Privacy gate

This repository is public. Machine-specific paths, private network details,
relationship-specific operational language, real chat ids, and secret-shaped
material must stay out of tracked files and future commit messages.

The privacy gate files are vendored byte-identically from `emiltsoi/diploid-agent`:
`probes/privacy_scan.py`, `probes/privacy-pre-push`, `probes/privacy-ci-scan`, and
`tests/test_privacy_scan.py`. Do not edit those copies directly in this repository.
After a canonical change lands in `diploid-agent`, sync and verify it with:

```bash
python probes/sync_privacy_scan.py --canonical-root /path/to/diploid-agent
python probes/check_privacy_scan_sync.py --canonical-root /path/to/diploid-agent
```

Commit the synced files and `probes/privacy-scan-source.json` together. CI checks
out the pinned canonical commit and verifies that the vendored files are exact.

Install the local pre-push hook once per clone:

```bash
ln -sf ../../probes/privacy-pre-push .git/hooks/pre-push
```

Run the worktree scan manually with:

```bash
python probes/privacy_scan.py --worktree
```

The hook and CI also vet branch/tag ref names, annotated tag messages, GitHub
ref metadata, and pull-request title/body metadata (including PR edit events).
Tag pushes trigger CI; annotated tags are resolved through the pushed ref so
their tag-object messages are scanned rather than only their peeled commits.

## Test

```bash
python -m pytest
```

Fleet interop tests (require a running Hermes gateway) are marked with `pytest.mark.fleet`:

```bash
python -m pytest -m fleet
```

## Cross-harness mesh

The mesh is one envelope/signature family shared by several runtimes:

- **Hermes** agents use [`hermes-mesh`](https://github.com/emiltsoi/hermes-mesh), which adds a `mesh` platform adapter and `mesh_send`/`mesh_list` tools.
- **OpenClaw** agents use [`openclaw-mesh`](https://github.com/emiltsoi/openclaw-mesh), a plugin that receives `[mesh]` webhooks and injects them as agent turns.
- **diploid-agent** agents use [`diploid-mesh`](https://github.com/emiltsoi/diploid-mesh) (this repo), a state plugin that exposes the same envelope and MCP tools over the diploid harness.
- **DSH** agents use [`dsh-fleet-mesh`](https://github.com/emiltsoi/dsh-fleet-mesh), a session-aware mesh relay and toolset for DSH deployments.

Hermes, OpenClaw, and diploid-agent use the same `mesh-peer-registry` server and the same on-disk vault format (`mesh/agents/<name>/identity.yaml`), so a Hermes agent can `mesh_send` to a diploid agent, and a diploid agent can reply to an OpenClaw agent, without a custom translator. `dsh-fleet-mesh` implements the same wire-envelope/signing family with its own deployment cache and registry client, and is operational and tested.

```
Hermes fleet        mesh-peer-registry       OpenClaw          diploid-agent
   │                        │                  │                  │
   │  [mesh] + Ed25519 sig  │                  │  [mesh] + sig    │
   └────────────webhook─────┼──────────────────┼────────────────▶│
                            │  public keys /   │                  │
                            │  peer URLs       │                  │
```

The registry is optional for loopback-only fleets — a shared file-based vault (`~/.mesh/agents`) is enough — but it makes multi-host discovery simple.

## Project links

- Source: <https://github.com/emiltsoi/diploid-mesh>
- Mesh protocol / shared primitives: <https://github.com/emiltsoi/mesh-peer-registry>
- Hermes gateway bridge: <https://github.com/emiltsoi/hermes-mesh>
- OpenClaw bridge: <https://github.com/emiltsoi/openclaw-mesh>
- DSH fleet bridge: <https://github.com/emiltsoi/dsh-fleet-mesh>

## License

[MIT](LICENSE)
