# Capability map: Universal MCP Gateway

| Module | Responsibility | Depends on |
|---|---|---|
| gateway-router | Expose one MCP endpoint and route namespaced tool calls | upstream-manager, queue |
| upstream-manager | Start, stop, restart, health-check, and measure configured MCP processes | config |
| queue | Bound and serialize calls for exclusive upstreams; limit pooled concurrency | config |
| shared-work | Persist tasks, leases, locks, and small searchable memory in SQLite | config |

Build order: config -> queue/shared-work -> upstream-manager -> gateway-router -> CLI and release checks.

The first release proxies tools only. Resources, prompts, server-initiated sampling, and distributed scheduling remain explicit follow-up work.
