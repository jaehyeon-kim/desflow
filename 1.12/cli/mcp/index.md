# desflow mcp

Offers the desflow commands as tools to an AI assistant on your machine. It needs the `mcp` extra: `uv tool install "desflow[mcp]"`, or `pip install "desflow[mcp]"`. The assistant starts it, so you put the command into its settings:

```bash
# An MCP client runs this; in a terminal it waits for messages until Ctrl+D
desflow mcp --allow-changes
```

`--allow-changes` adds the tools that write files or send records. [MCP Server](https://jaehyeon.me/desflow/latest/ai/mcp-server/index.md) lists every tool and shows the settings.

## Help

```text
Usage: desflow mcp [OPTIONS]

  Serve the desflow commands as MCP tools to an AI assistant on this machine.

  An MCP client starts the server as a process and exchanges messages with it
  over its standard input and output. Each tool runs the command of the same
  name. The tools that write are served only with --allow-changes, an option
  that shows in the client's configuration. Needs the mcp extra.

Options:
  --allow-changes  Also serve the tools that write: run, experiment, report and
                   get_example, test with fix, and fit with out and plot. A run
                   sends records to the blueprint's sinks, and the others write
                   files.
  --help           Show this message and exit.

  Examples:

    # Serve the tools that write nothing, as an MCP client starts the server

    $ desflow mcp

    # Also serve the tools that run models and write files

    $ desflow mcp --allow-changes
```
