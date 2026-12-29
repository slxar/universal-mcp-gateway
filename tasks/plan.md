# Release constraints

## Phase 4: Release

1. Add CLI documentation, changelog, security checks, and GitHub Actions tests.
2. Run the full suite, inspect the staged diff for secrets, tag `v0.1.0`, and publish the repository.

## Risks

| Risk | Mitigation |
|---|---|
| Upstream session is stateful | Default to `exclusive`; make sharing an explicit policy. |
| Process crashes during a side effect | Mark the call unknown; never replay automatically. |
| Lifecycle API becomes remote code execution | Allowlist server IDs and argv; loopback/token only. |
| SQLite lock contention | WAL mode, short transactions, bounded local scope. |
