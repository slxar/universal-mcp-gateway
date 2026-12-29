import textwrap

import pytest

from universal_mcp_gateway.config import ConfigError, load_config
from universal_mcp_gateway.gateway import UpstreamServer


def write_config(tmp_path, content: str):
    path = tmp_path / "gateway.toml"
    path.write_text(textwrap.dedent(content), encoding="utf-8")
    return path


def test_loads_gateway_and_stdio_server(tmp_path):
    config = load_config(
        write_config(
            tmp_path,
            """
            [gateway]
            host = "127.0.0.1"
            port = 8765
            database = "state.db"

            [servers.echo]
            transport = "stdio"
            command = "python"
            args = ["fake_server.py"]
            mode = "exclusive"
            max_in_flight = 1
            queue_limit = 4
            """,
        )
    )

    assert config.host == "127.0.0.1"
    assert config.port == 8765
    assert config.database == "state.db"
    assert config.servers["echo"].command == "python"
    assert config.servers["echo"].args == ("fake_server.py",)
    assert config.servers["echo"].mode == "exclusive"


@pytest.mark.parametrize("mode, slots", [("exclusive", 1), ("per_agent", 1), ("pool", 4)])
def test_upstream_capacity_per_process(tmp_path, mode, slots):
    config = load_config(
        write_config(
            tmp_path,
            f"""
            [servers.remote]
            transport = "streamable_http"
            url = "http://127.0.0.1:9000/mcp"
            mode = "{mode}"
            max_connections = 4
            """,
        )
    )
    status = UpstreamServer(config.servers["remote"]).status()
    assert status["mode"] == mode
    assert status["queue"]["max_in_flight"] == slots


def test_loads_http_pool_defaults(tmp_path):
    config = load_config(
        write_config(
            tmp_path,
            """
            [servers.remote]
            transport = "streamable_http"
            url = "http://127.0.0.1:9000/mcp"
            mode = "pool"
            max_connections = 2
            """,
        )
    )

    server = config.servers["remote"]
    assert server.url == "http://127.0.0.1:9000/mcp"
    assert server.max_connections == 2
    assert server.max_in_flight == 1
    assert server.queue_limit == 64


@pytest.mark.parametrize(
    "content, message",
    [
        ('[servers."bad id"]\ntransport = "stdio"\ncommand = "python"', "server id"),
        ('[servers.echo]\ntransport = "ftp"\ncommand = "python"', "transport"),
        ('[servers.echo]\ntransport = "stdio"', "command"),
        ('[servers.echo]\ntransport = "streamable_http"\nurl = "file:///tmp/x"', "url"),
        ('[servers.echo]\ntransport = "stdio"\ncommand = "python"\nmode = "shared"', "mode"),
    ],
)
def test_rejects_invalid_server_config(tmp_path, content, message):
    with pytest.raises(ConfigError, match=message):
        load_config(write_config(tmp_path, content))


def test_missing_file_is_a_config_error(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "missing.toml")
