"""Tiny newline-delimited MCP stdio server used by local integration tests."""

from __future__ import annotations

import json
import sys
import time


def send(message: dict) -> None:
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


for line in sys.stdin:
    if not line.strip():
        continue
    request = json.loads(line)
    method = request.get("method")
    request_id = request.get("id")
    if request_id is None:
        continue
    if method == "initialize":
        result = {
            "protocolVersion": request.get("params", {}).get("protocolVersion", "2025-06-18"),
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "fake", "version": "0.1.0"},
        }
    elif method == "tools/list":
        result = {
            "tools": [
                {
                    "name": "echo",
                    "description": "Echo a value",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"value": {"type": "string"}, "delay": {"type": "number"}},
                        "required": ["value"],
                    },
                }
            ]
        }
    elif method == "tools/call":
        arguments = request.get("params", {}).get("arguments", {})
        time.sleep(float(arguments.get("delay", 0)))
        result = {"content": [{"type": "text", "text": arguments.get("value", "")}], "isError": False}
    else:
        result = {}
    send({"jsonrpc": "2.0", "id": request_id, "result": result})
