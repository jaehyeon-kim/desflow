"""Plays one episode of the environment that app.py serves on port 8000."""

from openenv.core.env_server.mcp_types import CallToolAction
from openenv.core.mcp_client import MCPToolClient

with MCPToolClient(base_url="http://127.0.0.1:8000").sync() as shop:
    shop.reset(seed=2)
    shop.step(CallToolAction(tool_name="advance", arguments={"time": "15 min"}))
    answer = CallToolAction(tool_name="submit_answer", arguments={"fault": "none"})
    last = shop.step(answer)
    print(last.reward, last.done)
