"""Configuration loading and validation for the gateway."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import re
try:  # Python 3.11+
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib
from urllib.parse import urlparse


class ConfigError(ValueError):
    """Raised when the gateway configuration is missing or invalid."""


_SERVER_ID = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_MODES = {"exclusive", "per_agent", "pool"}
_TRANSPORTS = {"stdio", "streamable_http"}
_SHELL_MARKERS = set(";&|`$<>\n\r")


@dataclass(frozen=True)
class ServerConfig:
    id: str
    transport: str
    command: str | None = None
    args: tuple[str, ...] = ()
    url: str | None = None
    cwd: str | None = None
    env: dict[str, str] = field(default_factory=dict)
    mode: str = "exclusive"
    max_connections: int = 1
    max_in_flight: int = 1
    queue_limit: int = 64
    request_timeout: float = 120.0


@dataclass(frozen=True)
class GatewayConfig:
    host: str = "127.0.0.1"
    port: int = 8000
    database: str = "gateway.db"
    auth_token_env: str = "MCP_GATEWAY_TOKEN"
    servers: dict[str, ServerConfig] = field(default_factory=dict)


def load_config(path: str | Path) -> GatewayConfig:
    """Load and validate one TOML configuration file."""

    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"configuration file not found: {path}")

    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ConfigError(f"invalid TOML configuration: {exc}") from exc

    gateway = raw.get("gateway", {})
    if not isinstance(gateway, dict):
        raise ConfigError("gateway must be a table")

    host = gateway.get("host", "127.0.0.1")
    port = gateway.get("port", 8000)
    database = gateway.get("database", "gateway.db")
    auth_token_env = gateway.get("auth_token_env", "MCP_GATEWAY_TOKEN")
    _require_string(host, "gateway host")
    _require_string(database, "gateway database")
    _require_string(auth_token_env, "gateway auth_token_env")
    _require_int(port, "gateway port", 1, 65535)

    raw_servers = raw.get("servers", {})
    if not isinstance(raw_servers, dict):
        raise ConfigError("servers must be a table")

    servers: dict[str, ServerConfig] = {}
    for server_id, values in raw_servers.items():
        if not isinstance(server_id, str) or not _SERVER_ID.fullmatch(server_id) or "__" in server_id:
            raise ConfigError(f"invalid server id: {server_id!r}")
        if not isinstance(values, dict):
            raise ConfigError(f"server {server_id} must be a table")
        servers[server_id] = _parse_server(server_id, values)

    return GatewayConfig(
        host=host,
        port=port,
        database=database,
        auth_token_env=auth_token_env,
        servers=servers,
    )


def _parse_server(server_id: str, values: dict[str, object]) -> ServerConfig:
    transport = values.get("transport")
    if transport not in _TRANSPORTS:
        raise ConfigError(f"server {server_id} transport must be stdio or streamable_http")

    mode = values.get("mode", "exclusive")
    if mode not in _MODES:
        raise ConfigError(f"server {server_id} mode must be exclusive, per_agent, or pool")

    max_connections = values.get("max_connections", 1 if mode != "pool" else 1)
    max_in_flight = values.get("max_in_flight", 1)
    queue_limit = values.get("queue_limit", 64)
    request_timeout = values.get("request_timeout", 120.0)
    _require_int(max_connections, f"server {server_id} max_connections", 1, 16)
    _require_int(max_in_flight, f"server {server_id} max_in_flight", 1, 64)
    _require_int(queue_limit, f"server {server_id} queue_limit", 0, 10000)
    if not isinstance(request_timeout, (int, float)) or request_timeout <= 0 or request_timeout > 3600:
        raise ConfigError(f"server {server_id} request_timeout must be between 0 and 3600 seconds")

    args = values.get("args", [])
    if not isinstance(args, list) or not all(isinstance(item, str) for item in args):
        raise ConfigError(f"server {server_id} args must be an array of strings")

    cwd = values.get("cwd")
    if cwd is not None:
        _require_string(cwd, f"server {server_id} cwd")

    env = values.get("env", {})
    if not isinstance(env, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in env.items()):
        raise ConfigError(f"server {server_id} env must be a string table")

    command: str | None = None
    url: str | None = None
    if transport == "stdio":
        command = values.get("command")
        _require_string(command, f"server {server_id} command")
        if _SHELL_MARKERS.intersection(command):
            raise ConfigError(f"server {server_id} command must not contain shell operators")
    else:
        url = values.get("url")
        _require_string(url, f"server {server_id} url")
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ConfigError(f"server {server_id} url must be an http(s) URL")

    return ServerConfig(
        id=server_id,
        transport=transport,
        command=command,
        args=tuple(args),
        url=url,
        cwd=cwd,
        env=dict(env),
        mode=mode,
        max_connections=max_connections,
        max_in_flight=max_in_flight,
        queue_limit=queue_limit,
        request_timeout=float(request_timeout),
    )


def _require_string(value: object, label: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{label} must be a non-empty string")


def _require_int(value: object, label: str, minimum: int, maximum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ConfigError(f"{label} must be between {minimum} and {maximum}")
