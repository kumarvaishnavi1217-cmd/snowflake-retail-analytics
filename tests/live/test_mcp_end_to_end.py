"""Live end-to-end test: start the MCP server over stdio (as Claude Desktop would) and call its tools against
Snowflake. Needs credentials, so it only runs with RUN_LIVE=1:  RUN_LIVE=1 pytest tests/live -q -s"""

import json
import os
import sys

import anyio
import pytest

pytestmark = pytest.mark.skipif(os.environ.get("RUN_LIVE") != "1", reason="live Snowflake test; set RUN_LIVE=1")


async def _session_calls(calls):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    params = StdioServerParameters(command=sys.executable, args=["-m", "mcp_server.server"], env=dict(os.environ))
    out = []
    async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
        await session.initialize()
        tools = await session.list_tools()
        out.append(sorted(t.name for t in tools.tools))
        for name, args in calls:
            res = await session.call_tool(name, args)
            payload = res.structured_content or json.loads(res.content[0].text)
            out.append(payload.get("result", payload))
    return out


def test_agent_can_discover_and_query_metrics():
    tools, catalog, by_country, rejected = anyio.run(
        _session_calls,
        [
            ("list_metrics", {}),
            (
                "query_metrics",
                {
                    "metrics": ["net_revenue", "orders", "customers"],
                    "dimensions": ["lines.country"],
                    "order_by": "net_revenue",
                    "limit": 5,
                },
            ),
            ("query_metrics", {"metrics": ["profit"]}),
        ],
    )
    assert tools == ["list_metrics", "query_metrics"]
    assert "lines.net_revenue" in catalog["metrics"]
    assert by_country["rows"][0]["country"] == "United Kingdom"
    assert "unknown metric" in rejected["error"]
    print(json.dumps(by_country["rows"][:3], indent=1))
