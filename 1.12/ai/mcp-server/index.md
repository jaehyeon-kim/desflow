# MCP Server

`desflow mcp` serves the desflow commands as tools to an AI assistant on the same machine. MCP, the Model Context Protocol, lets an assistant find the tools of a server and call them, each with named parameters. The assistant starts `desflow mcp` as a process of its own, and each tool runs one desflow command.

The [plugin](https://jaehyeon.me/desflow/latest/ai/plugin/index.md) starts the server for Claude Code, Codex and Antigravity, with the [skill](https://jaehyeon.me/desflow/latest/ai/agent-skill/index.md). This page sets the server up for another assistant, or for one without the plugin.

To let an agent start, watch and change simulations that run on `desflow serve`, use the tools of that server instead, as [AI Agent Control](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md) shows.

______________________________________________________________________

## Install

The server needs the `mcp` extra:

**uv:**

```bash
uv tool install "desflow[mcp]"
```

**pip:**

```bash
pip install "desflow[mcp]"
```

Without the extra, `desflow mcp` exits with an error that names the `pip install` command.

______________________________________________________________________

## Add It to an Assistant

The server needs the command `desflow` and the argument `mcp`. It reads a relative path in a tool call from the folder the client starts it in, which the client chooses, so ask for absolute paths when a tool does not find a file.

In Claude Code, run this in the project's folder, to add the server for that project:

```bash
# Writes .mcp.json in this folder
claude mcp add --scope project desflow -- desflow mcp
```

In Codex, this adds the server:

```bash
codex mcp add desflow -- desflow mcp
```

Another assistant that reads MCP servers from a JSON file takes this entry, under the key its documentation names:

```json
{
  "mcpServers": {
    "desflow": {
      "command": "desflow",
      "args": ["mcp"]
    }
  }
}
```

Then ask for something that needs a tool, such as "check shop.yaml with desflow".

______________________________________________________________________

## Read-Only Tools

The server always offers these seven tools. The other commands, such as `discover`, `compare`, `payload` and `warmup`, are not among them, so run those in a terminal.

`check`, `explain` and `test` load a Python file by running its code, which can write files, so give them only Python files you trust. `explain` takes no low-level model.

Each tool takes the arguments and options of its command as parameters, with the same names, and `variables` fills `${NAME}` in a blueprint as `--var` does:

| Tool            | Command                                    | Returns                                   |
| --------------- | ------------------------------------------ | ----------------------------------------- |
| `check`         | `desflow check`                            | what the command prints                   |
| `explain`       | `desflow explain --json`                   | the JSON document that the command prints |
| `test`          | `desflow test`                             | what the command prints                   |
| `fit`           | `desflow fit`, which needs the `fit` extra | what the command prints                   |
| `dist`          | `desflow dist`                             | what the command prints                   |
| `schema`        | `desflow schema`                           | the blueprint JSON Schema                 |
| `list_examples` | `desflow examples list`                    | what the command prints                   |

A tool that returns a JSON document gives it as the result's structured content and as text. When the command logs a warning, the document of `run` and `explain` has the key `warnings`, for example when a model asks for more workers than its `max_cap`. A tool that returns what the command prints gives its warnings first. A tool whose command fails returns an error with the command's message. Each call runs in a process of its own, so a long run does not hold up another call. When the assistant cancels a call, its command ends.

______________________________________________________________________

## Tools That Write Files

`desflow mcp --allow-changes` also offers four tools, and three parameters of two tools above:

| Tool          | Command                 | Returns                                                                                                                                      |
| ------------- | ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `run`         | `desflow run --summary` | the JSON document that `--summary` writes: the run's statistics, or with `replications` the seeds, the summary and each replication's values |
| `experiment`  | `desflow experiment`    | what the command prints                                                                                                                      |
| `report`      | `desflow report`        | what the command prints                                                                                                                      |
| `get_example` | `desflow examples get`  | what the command prints                                                                                                                      |

`test` gains `fix`, which writes the statistics into the expected values that differ, and `fit` gains `out` and `plot`, which write the best fit and a picture of the fits. A run sends its records to the blueprint's sinks, such as a Kafka topic or a table, and the other tools write files.

The server marks the four tools, and `test` and `fit` when it offers their writing parameters, as destructive, and the others as read-only, so a client can ask before it runs one.

The plugin starts the server without the option. To allow these tools, add `--allow-changes` at the end of the command in [Add It to an Assistant](#add-it-to-an-assistant), after `desflow mcp`. With the plugin installed as well, the assistant then has two servers, and the tools that write are in yours. Add the option only for a project whose sinks it may write to. The option is part of the server's entry in the assistant's settings, so a project that shares that file shares the option.

[Write the Result to a File](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#write-the-result-to-a-file) lists the keys of the `run` tool's document.

______________________________________________________________________

## Full Files

Full files

```json
{
  "mcpServers": {
    "desflow": {
      "command": "desflow",
      "args": ["mcp"]
    }
  }
}
```
