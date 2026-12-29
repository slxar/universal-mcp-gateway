import asyncio
import sys
from pathlib import Path

import httpx
from mcp import types

from universal_mcp_gateway.config import GatewayConfig, ServerConfig
from universal_mcp_gateway.gateway import GatewayRuntime


def test_stdio_upstream_is_discovered_and_called(tmp_path):
    async def scenario():
        config = GatewayConfig(
            database=str(tmp_path / "gateway.db"),
            servers={
                "echo": ServerConfig(
                    id="echo",
                    transport="stdio",
                    command=sys.executable,
                    args=(str(Path(__file__).with_name("fake_mcp_server.py")),),
                    mode="exclusive",
                    queue_limit=8,
                )
            },
        )
        runtime = GatewayRuntime(config)
        try:
            await runtime.initialize()
            assert "echo__echo" in runtime.catalog

            results = await asyncio.gather(
                runtime.call_public_tool("echo__echo", {"value": "first", "delay": 0.05}),
                runtime.call_public_tool("echo__echo", {"value": "second"}),
            )
            for result, expected in zip(results, ("first", "second")):
                assert isinstance(result, types.CallToolResult)
                assert result.isError is False
                assert result.content[0].text == expected
        finally:
            await runtime.close()

    asyncio.run(scenario())


def test_shared_work_tools_use_the_persistent_store(tmp_path):
    async def scenario():
        runtime = GatewayRuntime(GatewayConfig(database=str(tmp_path / "gateway.db")))
        try:
            await runtime.initialize()
            assert set(runtime.catalog) == {
                "gateway__status",
                "gateway__task_create",
                "gateway__task_list",
                "gateway__task_claim",
                "gateway__task_update",
                "gateway__lock_acquire",
                "gateway__lock_release",
                "gateway__memory_put",
                "gateway__memory_search",
            }
            created = await runtime.call_public_tool(
                "gateway__task_create",
                {"title": "Coordinate agents", "project": "gateway", "agent_id": "agent-a"},
            )
            claimed = await runtime.call_public_tool(
                "gateway__task_claim",
                {"task_id": created["id"], "agent_id": "agent-a"},
            )
            updated = await runtime.call_public_tool(
                "gateway__task_update",
                {
                    "task_id": created["id"],
                    "agent_id": "agent-a",
                    "changes": {"status": "completed"},
                    "expected_version": claimed["version"],
                },
            )
            lock = await runtime.call_public_tool(
                "gateway__lock_acquire",
                {"resource": "gateway.py", "owner": "agent-a"},
            )

            assert updated["status"] == "completed"
            assert lock["owner"] == "agent-a"
        finally:
            await runtime.close()

    asyncio.run(scenario())


def test_http_control_plane_requires_configured_bearer_token(tmp_path, monkeypatch):
    async def scenario():
        monkeypatch.setenv("MCP_GATEWAY_TOKEN", "test-token")
        runtime = GatewayRuntime(GatewayConfig(database=str(tmp_path / "gateway.db")))
        try:
            app = runtime.http_app()
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://gateway") as client:
                unauthorized = await client.get("/health")
                authorized = await client.get("/health", headers={"Authorization": "Bearer test-token"})
            assert unauthorized.status_code == 401
            assert authorized.status_code == 200
        finally:
            await runtime.close()

    asyncio.run(scenario())


def test_upstream_restart_reopens_a_stopped_queue(tmp_path):
    async def scenario():
        config = GatewayConfig(
            database=str(tmp_path / "gateway.db"),
            servers={
                "echo": ServerConfig(
                    id="echo",
                    transport="stdio",
                    command=sys.executable,
                    args=(str(Path(__file__).with_name("fake_mcp_server.py")),),
                )
            },
        )
        runtime = GatewayRuntime(config)
        try:
            await runtime.initialize()
            stopped = await runtime.stop_server("echo")
            assert stopped["state"] == "stopped"
            failed = await runtime.call_public_tool("echo__echo", {"value": "stopped"})
            assert failed.isError is True

            restarted = await runtime.restart_server("echo")
            assert restarted["state"] == "running"
            result = await runtime.call_public_tool("echo__echo", {"value": "running"})
            assert result.content[0].text == "running"
        finally:
            await runtime.close()

    asyncio.run(scenario())
