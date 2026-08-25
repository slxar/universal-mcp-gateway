import pytest

from universal_mcp_gateway.gateway import GatewayError, parse_public_tool_name, public_tool_name


def test_public_tool_name_is_stable_and_namespaced():
    assert public_tool_name("github", "search_issues") == "github__search_issues"
    assert parse_public_tool_name("github__search_issues") == ("github", "search_issues")


def test_public_tool_name_rejects_ambiguous_names():
    with pytest.raises(GatewayError):
        public_tool_name("github__nested", "tool")
    with pytest.raises(GatewayError):
        parse_public_tool_name("gateway__status")
    with pytest.raises(GatewayError):
        parse_public_tool_name("missing_separator")
