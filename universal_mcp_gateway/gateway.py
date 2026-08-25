"""MCP proxy, upstream supervisor, shared-work tools, and CLI."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass
import hmac
import json
import os
from pathlib import Path
import time
from typing import Any, Awaitable, Callable
from urllib import request as urlrequest

from jsonschema import ValidationError as JsonSchemaError
from jsonschema import validate as validate_json

try:
    import psutil
except ImportError:  # pragma: no cover - optional until package installation
    psutil = None

from mcp import types
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client
from mcp.server.fastmcp import FastMCP
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from .config import GatewayConfig, ServerConfig, load_config
from .queueing import CallTimeoutError, QueueClosedError, QueueFullError, ServerQueue
from .store import ConflictError, NotFoundError, TaskStore, ValidationError


class GatewayError(ValueError):
    """Raised for invalid or ambiguous public gateway names."""


def public_tool_name(server_id: str, tool_name: str) -> str:
    if not server_id or "__" in server_id or server_id == "gateway":
        raise GatewayError("server id cannot be empty, contain '__', or be gateway")
    if not tool_name or "__" in tool_name or tool_name.startswith("gateway"):
        raise GatewayError("upstream tool name cannot be empty, contain '__', or start with gateway")
    return f"{server_id}__{tool_name}"


def parse_public_tool_name(name: str) -> tuple[str, str]:
    if not isinstance(name, str) or "__" not in name:
        raise GatewayError("tool name must use '<server>__<tool>'")
    server_id, tool_name = name.split("__", 1)
    if server_id == "gateway" or not server_id or not tool_name or "__" in tool_name:
        raise GatewayError("ambiguous or reserved gateway tool name")
    return server_id, tool_name


@dataclass
class _ConnectionSlot:
    stack: AsyncExitStack | None = None
    session: ClientSession | None = None
    busy: bool = False
    pid: int | None = None
    owner_task: asyncio.Task[None] | None = None
    ready: asyncio.Future[ClientSession] | None = None
    stop_event: asyncio.Event | None = None


class UpstreamServer:
    """Keep configured upstream sessions warm and route calls through a queue."""

    def __init__(self, config: ServerConfig) -> None:
        self.config = config
        slot_count = config.max_connections if config.mode == "pool" else 1
        self._slots = [_ConnectionSlot() for _ in range(slot_count)]
        self._slot_condition = asyncio.Condition()
        self._lifecycle_lock = asyncio.Lock()
        self._queue = ServerQueue(
            config.id,
            max_in_flight=slot_count,
            max_queue_size=config.queue_limit,
        )
        self._last_error: str | None = None
        self._started_at: float | None = None

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._queue.closed:
                slot_count = len(self._slots)
                self._queue = ServerQueue(
                    self.config.id,
                    max_in_flight=slot_count,
                    max_queue_size=self.config.queue_limit,
                )
            if self._slots[0].session is not None:
                return
            try:
                await self._ensure_slot(self._slots[0])
                self._started_at = time.time()
                self._last_error = None
            except Exception as exc:
                self._last_error = _safe_error(exc)
                raise

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            self._queue.close()
            try:
                await asyncio.wait_for(self._wait_for_idle(), timeout=5)
            except asyncio.TimeoutError:
                self._last_error = "active calls did not finish before stop timeout"
            for slot in self._slots:
                if slot.stop_event is not None:
                    slot.stop_event.set()
                if slot.owner_task is not None:
                    try:
                        await slot.owner_task
                    except BaseException as exc:  # pragma: no cover - transport-specific cleanup
                        self._last_error = _safe_error(exc)
                slot.owner_task = None
                slot.ready = None
                slot.stop_event = None
                slot.busy = False
            self._started_at = None

    async def restart(self) -> None:
        await self.stop()
        await self.start()

    async def list_tools(self) -> list[types.Tool]:
        async def operation(session: ClientSession) -> list[types.Tool]:
            result = await session.list_tools()
            return result.tools

        return await self._submit(operation)

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> types.CallToolResult:
        async def operation(session: ClientSession) -> types.CallToolResult:
            return await session.call_tool(name, arguments)

        return await self._submit(operation)

    def status(self) -> dict[str, Any]:
        stats = self._queue.stats()
        pid = self._process_pid()
        rss = None
        cpu = None
        if pid is not None and psutil is not None:
            try:
                process = psutil.Process(pid)
                rss = process.memory_info().rss
                cpu = process.cpu_percent(interval=None)
            except (psutil.Error, OSError):
                pass
        if self._last_error:
            state = "error"
        elif any(slot.session is not None for slot in self._slots):
            state = "running"
        else:
            state = "stopped"
        return {
            "id": self.config.id,
            "transport": self.config.transport,
            "mode": self.config.mode,
            "state": state,
            "pid": pid,
            "cpu_percent": cpu,
            "rss_bytes": rss,
            "started_at": self._started_at,
            "last_error": self._last_error,
            "queue": stats.__dict__,
        }

    async def _submit(self, operation: Callable[[ClientSession], Awaitable[Any]]) -> Any:
        async def invoke() -> Any:
            slot = await self._acquire_slot()
            try:
                session = await self._ensure_slot(slot)
                return await operation(session)
            except Exception as exc:
                self._last_error = _safe_error(exc)
                raise
            finally:
                await self._release_slot(slot)

        return await self._queue.submit(invoke, timeout=self.config.request_timeout)

    async def _acquire_slot(self) -> _ConnectionSlot:
        async with self._slot_condition:
            while True:
                for slot in self._slots:
                    if not slot.busy:
                        slot.busy = True
                        return slot
                await self._slot_condition.wait()

    async def _release_slot(self, slot: _ConnectionSlot) -> None:
        async with self._slot_condition:
            slot.busy = False
            self._slot_condition.notify()

    async def _ensure_slot(self, slot: _ConnectionSlot) -> ClientSession:
        if slot.session is not None:
            return slot.session
        if slot.owner_task is None:
            loop = asyncio.get_running_loop()
            slot.ready = loop.create_future()
            slot.stop_event = asyncio.Event()
            slot.owner_task = asyncio.create_task(self._connection_owner(slot))
        if slot.ready is None:  # pragma: no cover - defensive invariant
            raise RuntimeError("connection slot has no readiness future")
        return await slot.ready

    async def _connection_owner(self, slot: _ConnectionSlot) -> None:
        stack = AsyncExitStack()
        try:
            if self.config.transport == "stdio":
                env = os.environ.copy()
                env.update(self.config.env)
                params = StdioServerParameters(
                    command=self.config.command or "",
                    args=list(self.config.args),
                    env=env,
                    cwd=self.config.cwd,
                )
                read_stream, write_stream = await stack.enter_async_context(stdio_client(params))
            else:
                read_stream, write_stream, _ = await stack.enter_async_context(
                    streamable_http_client(self.config.url or "")
                )
            session = await stack.enter_async_context(ClientSession(read_stream, write_stream))
            await session.initialize()
            slot.stack = stack
            slot.session = session
            slot.pid = self._process_pid()
            self._started_at = self._started_at or time.time()
            if slot.ready is not None and not slot.ready.done():
                slot.ready.set_result(session)
            if slot.stop_event is not None:
                await slot.stop_event.wait()
        except Exception as exc:
            self._last_error = _safe_error(exc)
            if slot.ready is not None and not slot.ready.done():
                slot.ready.set_exception(exc)
        finally:
            try:
                await stack.aclose()
            except Exception as exc:  # pragma: no cover - transport-specific cleanup
                self._last_error = _safe_error(exc)
            slot.stack = None
            slot.session = None
            slot.pid = None

    async def _wait_for_idle(self) -> None:
        async with self._slot_condition:
            while any(slot.busy for slot in self._slots):
                await self._slot_condition.wait()

    def _process_pid(self) -> int | None:
        if self.config.transport != "stdio" or psutil is None:
            return None
        try:
            current = psutil.Process()
            candidates = current.children(recursive=True)
            command = self.config.command or ""
            for child in candidates:
                try:
                    cmdline = child.cmdline()
                except (psutil.Error, OSError):
                    continue
                if command in cmdline or (cmdline and Path(cmdline[0]).name == Path(command).name):
                    return child.pid
        except (psutil.Error, OSError):
            return None
        return None


class GatewayRuntime:
    """Own the MCP server, upstream registry, and shared-work database."""

    def __init__(self, config: GatewayConfig, *, config_path: str | Path | None = None) -> None:
        self.config = config
        self.config_path = Path(config_path) if config_path else None
        database = Path(config.database).expanduser()
        if self.config_path and not database.is_absolute():
            database = self.config_path.parent / database
        self.store = TaskStore(database)
        self.upstreams = {server_id: UpstreamServer(server) for server_id, server in config.servers.items()}
        self.catalog: dict[str, tuple[str, types.Tool]] = {}
        self._catalog_lock = asyncio.Lock()
        self.mcp = FastMCP(
            "Universal MCP Gateway",
            instructions="Routes namespaced MCP tools and provides shared work coordination.",
            host=config.host,
            port=config.port,
            streamable_http_path="/mcp",
        )
        self._register_protocol_handlers()
        self._register_admin_routes()

    async def initialize(self) -> None:
        await self.refresh_catalog()

    async def refresh_catalog(self) -> list[types.Tool]:
        async with self._catalog_lock:
            next_catalog = {name: ("gateway", tool) for name, tool in GATEWAY_TOOL_MAP.items()}
            for server_id, upstream in self.upstreams.items():
                try:
                    tools = await upstream.list_tools()
                except Exception as exc:
                    # Keep a previously discovered catalog during a transient outage.
                    self._remember_upstream_error(server_id, exc)
                    for name, (owner, tool) in self.catalog.items():
                        if owner == server_id:
                            next_catalog[name] = (owner, tool)
                    continue
                for tool in tools:
                    public_name = public_tool_name(server_id, tool.name)
                    if public_name in next_catalog:
                        raise GatewayError(f"duplicate public tool name: {public_name}")
                    next_catalog[public_name] = (server_id, tool)
            self.catalog = next_catalog
            return [tool for _, tool in self.catalog.values()]

    async def call_public_tool(self, name: str, arguments: dict[str, Any]) -> types.CallToolResult | dict[str, Any]:
        if name not in self.catalog:
            await self.refresh_catalog()
        route = self.catalog.get(name)
        if route is None:
            return _error_result("UNKNOWN_TOOL", f"unknown gateway tool: {name}")
        owner, tool = route
        if not isinstance(arguments, dict):
            return _error_result("VALIDATION_ERROR", "tool arguments must be an object")
        try:
            validate_json(instance=arguments, schema=tool.inputSchema)
        except JsonSchemaError as exc:
            return _error_result("VALIDATION_ERROR", exc.message)
        if owner == "gateway":
            try:
                return await self._call_gateway_tool(name, arguments)
            except (ConflictError, NotFoundError, ValidationError) as exc:
                return _error_result(type(exc).__name__.upper(), str(exc))
        upstream = self.upstreams[owner]
        _, upstream_name = parse_public_tool_name(name)
        try:
            return await upstream.call_tool(upstream_name, arguments)
        except QueueFullError as exc:
            return _error_result("QUEUE_FULL", str(exc))
        except QueueClosedError as exc:
            return _error_result("SERVER_STOPPED", str(exc))
        except CallTimeoutError as exc:
            return _error_result("TIMEOUT", str(exc))
        except Exception as exc:
            return _error_result("UPSTREAM_ERROR", _safe_error(exc))

    def status(self) -> dict[str, Any]:
        return {
            "version": "0.1.0",
            "host": self.config.host,
            "port": self.config.port,
            "tools": len(self.catalog),
            "servers": [upstream.status() for upstream in self.upstreams.values()],
        }

    async def start_server(self, server_id: str) -> dict[str, Any]:
        upstream = self._get_upstream(server_id)
        await upstream.start()
        await self.refresh_catalog()
        return upstream.status()

    async def stop_server(self, server_id: str) -> dict[str, Any]:
        upstream = self._get_upstream(server_id)
        await upstream.stop()
        return upstream.status()

    async def restart_server(self, server_id: str) -> dict[str, Any]:
        upstream = self._get_upstream(server_id)
        await upstream.restart()
        await self.refresh_catalog()
        return upstream.status()

    async def close(self) -> None:
        for upstream in self.upstreams.values():
            await upstream.stop()
        self.store.close()

    def http_app(self):
        app = self.mcp.streamable_http_app()
        token = os.environ.get(self.config.auth_token_env)
        if token:
            app.add_middleware(BearerMiddleware, token=token)
        return app

    async def run_http(self) -> None:
        import uvicorn

        server = uvicorn.Server(
            uvicorn.Config(
                self.http_app(),
                host=self.config.host,
                port=self.config.port,
                log_level="info",
            )
        )
        await server.serve()

    async def run_stdio(self) -> None:
        await self.mcp.run_stdio_async()

    def _register_protocol_handlers(self) -> None:
        server = self.mcp._mcp_server

        @server.list_tools()
        async def list_tools():
            if not self.catalog:
                await self.refresh_catalog()
            return [tool for _, tool in self.catalog.values()]

        @server.call_tool(validate_input=False)
        async def call_tool(name: str, arguments: dict[str, Any]):
            return await self.call_public_tool(name, arguments)

    def _register_admin_routes(self) -> None:
        @self.mcp.custom_route("/health", methods=["GET"])
        async def health(_: Request):
            return JSONResponse({"ok": True})

        @self.mcp.custom_route("/v1/status", methods=["GET"])
        async def status(_: Request):
            return JSONResponse(self.status())

        @self.mcp.custom_route("/v1/servers/{server_id}/start", methods=["POST"])
        async def start(request: Request):
            return await self._lifecycle_response(request, "start")

        @self.mcp.custom_route("/v1/servers/{server_id}/stop", methods=["POST"])
        async def stop(request: Request):
            return await self._lifecycle_response(request, "stop")

        @self.mcp.custom_route("/v1/servers/{server_id}/restart", methods=["POST"])
        async def restart(request: Request):
            return await self._lifecycle_response(request, "restart")

    async def _lifecycle_response(self, request: Request, action: str) -> JSONResponse:
        server_id = request.path_params["server_id"]
        try:
            result = await getattr(self, f"{action}_server")(server_id)
        except KeyError:
            return JSONResponse(_error_payload("NOT_FOUND", f"unknown server: {server_id}"), status_code=404)
        except Exception as exc:
            return JSONResponse(_error_payload("LIFECYCLE_ERROR", _safe_error(exc)), status_code=409)
        return JSONResponse(result)

    def _get_upstream(self, server_id: str) -> UpstreamServer:
        try:
            return self.upstreams[server_id]
        except KeyError as exc:
            raise KeyError(server_id) from exc

    def _remember_upstream_error(self, server_id: str, exc: Exception) -> None:
        upstream = self.upstreams[server_id]
        upstream._last_error = _safe_error(exc)

    async def _call_gateway_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if name == "gateway__status":
            return self.status()
        if name == "gateway__task_create":
            return self.store.create_task(
                arguments.get("title", ""),
                project=arguments.get("project", "default"),
                description=arguments.get("description", ""),
                created_by=arguments.get("agent_id", "mcp-client"),
            )
        if name == "gateway__task_list":
            return {"tasks": self.store.list_tasks(project=arguments.get("project"), status=arguments.get("status"))}
        if name == "gateway__task_claim":
            return self.store.claim_task(
                arguments.get("task_id", ""),
                arguments.get("agent_id", "mcp-client"),
                lease_seconds=arguments.get("lease_seconds", 300),
            )
        if name == "gateway__task_update":
            return self.store.update_task(
                arguments.get("task_id", ""),
                arguments.get("agent_id", "mcp-client"),
                arguments.get("changes", {}),
                expected_version=arguments.get("expected_version", 0),
            )
        if name == "gateway__lock_acquire":
            return self.store.acquire_lock(
                arguments.get("resource", ""),
                arguments.get("owner", "mcp-client"),
                lease_seconds=arguments.get("lease_seconds", 300),
            )
        if name == "gateway__lock_release":
            return {"released": self.store.release_lock(arguments.get("resource", ""), arguments.get("owner", "mcp-client"))}
        if name == "gateway__memory_put":
            return self.store.put_memory(
                arguments.get("project", "default"),
                arguments.get("namespace", "default"),
                arguments.get("content", ""),
                arguments.get("agent_id", "mcp-client"),
            )
        if name == "gateway__memory_search":
            return {
                "matches": self.store.search_memory(
                    arguments.get("query", ""),
                    project=arguments.get("project"),
                    namespace=arguments.get("namespace"),
                    limit=arguments.get("limit", 20),
                )
            }
        raise GatewayError(f"unknown gateway tool: {name}")


class BearerMiddleware(BaseHTTPMiddleware):
    """Require a configured bearer token for HTTP MCP and admin requests."""

    def __init__(self, app, *, token: str) -> None:
        super().__init__(app)
        self.token = token

    async def dispatch(self, request: Request, call_next):
        authorization = request.headers.get("authorization", "")
        if not hmac.compare_digest(authorization, f"Bearer {self.token}"):
            return JSONResponse(_error_payload("UNAUTHORIZED", "valid bearer token required"), status_code=401)
        return await call_next(request)


def _gateway_tool(name: str, description: str, properties: dict[str, Any], required: list[str] | None = None) -> types.Tool:
    return types.Tool(
        name=name,
        description=description,
        inputSchema={
            "type": "object",
            "properties": properties,
            "required": required or [],
            "additionalProperties": False,
        },
    )


GATEWAY_TOOL_LIST = [
    _gateway_tool("gateway__status", "Return gateway and upstream status.", {}),
    _gateway_tool(
        "gateway__task_create",
        "Create a shared task.",
        {"title": {"type": "string"}, "project": {"type": "string"}, "description": {"type": "string"}, "agent_id": {"type": "string"}},
        ["title"],
    ),
    _gateway_tool("gateway__task_list", "List shared tasks.", {"project": {"type": "string"}, "status": {"type": "string"}}),
    _gateway_tool(
        "gateway__task_claim",
        "Claim a task with a renewable lease.",
        {"task_id": {"type": "string"}, "agent_id": {"type": "string"}, "lease_seconds": {"type": "number"}},
        ["task_id"],
    ),
    _gateway_tool(
        "gateway__task_update",
        "Update a claimed task with optimistic versioning.",
        {"task_id": {"type": "string"}, "agent_id": {"type": "string"}, "changes": {"type": "object"}, "expected_version": {"type": "integer"}},
        ["task_id", "changes", "expected_version"],
    ),
    _gateway_tool(
        "gateway__lock_acquire",
        "Acquire a renewable resource lock.",
        {"resource": {"type": "string"}, "owner": {"type": "string"}, "lease_seconds": {"type": "number"}},
        ["resource"],
    ),
    _gateway_tool(
        "gateway__lock_release",
        "Release a resource lock owned by the caller.",
        {"resource": {"type": "string"}, "owner": {"type": "string"},
        },
        ["resource"],
    ),
    _gateway_tool(
        "gateway__memory_put",
        "Store a concise project memory record.",
        {"project": {"type": "string"}, "namespace": {"type": "string"}, "content": {"type": "string"}, "agent_id": {"type": "string"}},
        ["content"],
    ),
    _gateway_tool(
        "gateway__memory_search",
        "Search project memory records.",
        {"query": {"type": "string"}, "project": {"type": "string"}, "namespace": {"type": "string"}, "limit": {"type": "integer"}},
        ["query"],
    ),
]
GATEWAY_TOOL_MAP = {tool.name: tool for tool in GATEWAY_TOOL_LIST}


def _error_payload(code: str, message: str) -> dict[str, Any]:
    return {"error": {"code": code, "message": message}}


def _error_result(code: str, message: str) -> types.CallToolResult:
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=json.dumps(_error_payload(code, message)))],
        isError=True,
    )


def _safe_error(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"[:500]


def _control_request(base_url: str, path: str, method: str = "GET") -> dict[str, Any]:
    token = os.environ.get("MCP_GATEWAY_TOKEN")
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urlrequest.Request(base_url.rstrip("/") + path, method=method, headers=headers)
    with urlrequest.urlopen(req, timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Universal MCP Gateway")
    subparsers = parser.add_subparsers(dest="command", required=True)
    serve = subparsers.add_parser("serve", help="run the gateway")
    serve.add_argument("--config", required=True)
    serve.add_argument("--transport", choices=["streamable-http", "stdio"], default="streamable-http")
    for name in ("status", "start", "stop", "restart"):
        command = subparsers.add_parser(name)
        command.add_argument("--url", default="http://127.0.0.1:8000")
        if name != "status":
            command.add_argument("server_id")
    args = parser.parse_args(argv)
    if args.command == "serve":
        config = load_config(args.config)
        runtime = GatewayRuntime(config, config_path=args.config)

        async def run() -> None:
            try:
                await runtime.initialize()
                if args.transport == "stdio":
                    await runtime.run_stdio()
                else:
                    await runtime.run_http()
            finally:
                await runtime.close()

        try:
            asyncio.run(run())
        except KeyboardInterrupt:
            return 0
        return 0

    path = "/v1/status" if args.command == "status" else f"/v1/servers/{args.server_id}/{args.command}"
    print(json.dumps(_control_request(args.url, path, "GET" if args.command == "status" else "POST"), indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "GatewayError",
    "GatewayRuntime",
    "UpstreamServer",
    "main",
    "parse_public_tool_name",
    "public_tool_name",
]
