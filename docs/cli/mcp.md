# desflow mcp

Offers the desflow commands as tools to an AI assistant on your machine. It needs the `mcp` extra: `uv tool install "desflow[mcp]"`, or `pip install "desflow[mcp]"`. The assistant starts it, so you put the command into its settings:

```bash
# An MCP client runs this; in a terminal it waits for messages until Ctrl+D
desflow mcp --allow-changes
```

`--allow-changes` adds the tools that write files or send records. [MCP Server](../ai/mcp-server.md) lists every tool and shows the settings.

## Help

<!-- help: desflow mcp -->
