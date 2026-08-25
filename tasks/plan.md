# Implementation plan

## Phase 1: Contract and foundations

1. Add package metadata, safe defaults, example TOML, and the capability/spec documents.
2. Implement config parsing and validation.
3. Implement bounded async scheduling and prove exclusive ordering.

Checkpoint: focused config/queue tests pass.

## Phase 2: Shared work state

4. Implement SQLite WAL schema for tasks, leases, locks, and memory.
5. Add unit tests for lease expiry, optimistic version checks, and lock ownership.

Checkpoint: the store is usable with a temporary test database and no external service.

## Phase 3: MCP proxy and supervisor

6. Implement configured stdio and Streamable HTTP upstream connections.
7. Implement namespaced `tools/list` and `tools/call` routing with per-server queues.
8. Add process status, CPU/RSS sampling, and allowlisted start/stop/restart.
9. Add gateway task/lock/memory/status tools and the loopback admin API.

Checkpoint: local fake-upstream integration test passes for two concurrent callers.

## Phase 4: Release

10. Add CLI documentation, changelog, security checks, and GitHub Actions tests.
11. Run the full suite, inspect the staged diff for secrets, tag `v0.1.0`, and publish the repository.

## Risks

| Risk | Mitigation |
|---|---|
| Upstream session is stateful | Default to `exclusive`; make sharing an explicit policy. |
| Process crashes during a side effect | Mark the call unknown; never replay automatically. |
| Lifecycle API becomes remote code execution | Allowlist server IDs and argv; loopback/token only. |
| SQLite lock contention | WAL mode, short transactions, bounded local scope. |
