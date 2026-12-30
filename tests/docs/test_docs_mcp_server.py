"""The entry that the MCP Server page gives for other assistants is the plugin's."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SNIPPETS = ROOT / "docs" / "snippets" / "integrations"


def test_the_client_entry_is_the_plugins():
    entry = json.loads((SNIPPETS / "mcp.json").read_text(encoding="utf-8"))
    plugin = json.loads(
        (ROOT / "plugin" / "mcp_config.json").read_text(encoding="utf-8")
    )
    assert entry["mcpServers"] == plugin["mcpServers"]
