# AI Assistants

An AI coding assistant, such as Claude Code, Codex or Antigravity, can write, check and run a desflow model for you. It needs the rules of the library and the desflow commands, and the [plugin](https://jaehyeon.me/desflow/latest/ai/plugin/index.md) installs both. Then [ask for a model](https://jaehyeon.me/desflow/latest/ai/draft-a-model/index.md).

To let an agent work in a simulation that is running, rather than write one, see [AI Agent Control](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md). To find out how well an agent does, [test it](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-ai-agent/index.md) on a hidden fault.

______________________________________________________________________

## Parts

| Part                   | What it gives the assistant                                                                                                                                                            | Page                                                                              |
| ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| Agent skill            | a folder, `skills/desflow/`, of rules in the [Agent Skills](https://agentskills.io/specification) format: how to write, check, test and run a model, and how to run a study            | [Agent Skill](https://jaehyeon.me/desflow/latest/ai/agent-skill/index.md)         |
| MCP server             | `desflow mcp`, which runs on your machine and offers the desflow commands to an MCP client as tools; MCP, the Model Context Protocol, is the standard an assistant uses to call a tool | [MCP Server](https://jaehyeon.me/desflow/latest/ai/mcp-server/index.md)           |
| The server's MCP tools | a [desflow server](https://jaehyeon.me/desflow/latest/server/index.md) has tools of its own at `/mcp`: an agent finds, starts and changes the simulations on that server               | [AI Agent Control](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md)  |
| Plugin                 | one install for Claude Code, Codex or Antigravity that adds the skill and the MCP server together                                                                                      | [Plugin for AI Assistants](https://jaehyeon.me/desflow/latest/ai/plugin/index.md) |
| Schema and `llms.txt`  | the blueprint's JSON Schema and the pages of this site as text                                                                                                                         | below                                                                             |

The plugin is a package of the agent skill and `desflow mcp`. It starts the MCP server without `--allow-changes`, so the assistant gets the tools that write nothing. Install the skill without the plugin when your tool has no plugin support, and set up the MCP server by hand to allow the tools that write. The plugin does not install desflow, and its MCP server needs the `mcp` extra: see [Before You Install](https://jaehyeon.me/desflow/latest/ai/plugin/#before-you-install).

______________________________________________________________________

## Documentation as Plain Text

- **Schema.** Give the assistant `https://jaehyeon.me/desflow/latest/schema/blueprint.schema.json`, or the output of `desflow schema`, to validate what it writes.
- **Documentation as text.** `https://jaehyeon.me/desflow/latest/llms.txt` is an index of the pages, and `https://jaehyeon.me/desflow/latest/llms-full.txt` holds all of them in one file.
