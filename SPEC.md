# Spec: Universal MCP Gateway

## Objective

Provide one local MCP entry point for multiple coding agents. The gateway keeps configured upstream MCP services warm, serializes calls for services that only support one active connection, exposes safe lifecycle and resource status controls, and gives agents a small shared task/lock/memory surface.

## Assumptions

1. The first deployment is one developer workstation, not a multi-host cluster.
2. Python 3.10+ is available.
3. Upstream services are explicitly configured; the gateway never executes arbitrary commands received over MCP.
4. Streamable HTTP is the primary multi-agent transport. A stdio mode is provided for clients that cannot use HTTP.

## Tech stack

- Python 3.10+
- Official MCP Python SDK 1.x
- `asyncio`/AnyIO for concurrent sessions
- SQLite (WAL mode) for shared work state
- `psutil` for child-process CPU/RSS metrics
- TOML configuration via the Python standard library

## Commands

```bash
python -m pip install -e .
python -m pytest -q
python -m universal_mcp_gateway --help
python -m universal_mcp_gateway serve --config config.example.toml
```

## Public interfaces

### MCP data plane

- `POST /mcp`: one Streamable HTTP MCP endpoint for agents.
- `stdio` mode: one local gateway process per stdio-only agent.
- Upstream tools are exposed as `<server_id>__<tool_name>`.
- Gateway tools are namespaced as `gateway__*`.

### Admin control plane

The initial release exposes lifecycle controls through the local CLI and a loopback HTTP API, never as unrestricted MCP tools:

- `GET /v1/status`
- `POST /v1/servers/{id}/start`
- `POST /v1/servers/{id}/stop`
- `POST /v1/servers/{id}/restart`

Errors use `{ "error": { "code": "...", "message": "..." } }`. Configured server IDs are the only valid process-control targets.

### Shared-work MCP tools

- `gateway__task_create`, `gateway__task_list`, `gateway__task_claim`, `gateway__task_update`
- `gateway__lock_acquire`, `gateway__lock_release`
- `gateway__memory_put`, `gateway__memory_search`
- `gateway__status`

Task claims use a lease and optimistic version. Disconnected agents do not retain locks forever; expired leases are reclaimable.

## Connection and queue semantics

Each configured server declares one of:

- `exclusive`: one persistent upstream session and FIFO queue with `max_in_flight=1`.
- `per_agent`: one upstream session/process per gateway process. Use one stdio gateway process per agent when true downstream-agent isolation is required; the shared HTTP endpoint remains process-scoped in v0.1.
- `pool`: up to `max_connections` persistent upstream sessions.

Queues are bounded. A full queue fails fast with a structured `QUEUE_FULL` error. Queued calls can expire or be cancelled. The gateway never retries a side-effecting call after an upstream crash because the outcome may be unknown.

## Security boundaries

- Bind data and admin APIs to loopback by default.
- Require an optional bearer token for HTTP clients; keep the token outside the repository.
- Allowlist process commands in TOML; reject shell strings and arbitrary restart targets.
- Validate all JSON input and upstream response shapes at the boundary.
- Redact environment values and tokens from logs and status responses.
- Do not store full prompts, secrets, or raw agent transcripts in SQLite.

## Project structure

```text
universal_mcp_gateway/
  config.py       # TOML loading and validation
  queueing.py     # bounded per-server async scheduler
  store.py        # SQLite task/lock/memory persistence
  gateway.py      # MCP proxy, supervisor, metrics, admin routes, CLI
tests/            # unit and local integration tests
tasks/            # implementation plan and checklist
```

## Testing strategy

- Unit tests for config validation, queue limits/order/cancellation, leases, locks, and tool-name routing.
- Local integration test using a fake MCP stdio server and two concurrent gateway callers.
- No external MCP servers or production databases in tests.

## Boundaries

- Always: run focused tests after each slice; use parameterized SQLite queries; keep lifecycle commands allowlisted; keep the gateway loopback-only by default.
- Ask first: remote binding, new authentication providers, distributed queues, or deployment automation.
- Never: commit secrets, run arbitrary shell text, replay unknown side effects, or delete user data as part of tests.

## Success criteria

1. Two clients can call tools exposed by two configured upstreams through one gateway endpoint.
2. An exclusive upstream executes concurrent calls one at a time and reports queue depth.
3. `status`, `start`, `stop`, and `restart` target only configured services and report CPU/RSS where available.
4. Agents can create/claim/update tasks and acquire/release resource locks with lease expiry.
5. The complete local test suite passes without network or production data.

## Deferred work

Resources/prompts proxying, server-initiated sampling/elicitation, distributed state, semantic-memory adapters, dashboards, and systemd/Docker controllers are intentionally outside the first release.
