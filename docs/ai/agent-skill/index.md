# Agent Skill

The desflow skill gives an AI coding assistant the rules of the library, so that it writes, checks, tests and runs desflow models instead of guessing them.

The assistant can start from a description in words. When there is data from the real process, it can start from an [event log](../../build-a-model/build-from-your-data/discover-a-model.md) or from [sample records](../../generate-and-send-data/fields-and-values/records-from-sample-or-schema.md).

The skill is a folder, `skills/desflow/`, in the Agent Skills format that Claude Code and other assistants read. An assistant that supports the format loads the skill when a request mentions desflow, a blueprint, a test of a simulation model, or a SimPy model that streams records.

[Plugin for AI Assistants](../plugin.md) installs the skill in Claude Code, Codex or Antigravity, together with the [MCP server](../mcp-server.md), or copies the folder for another assistant.

---

## Tasks

| Task | What the assistant gives you |
|---|---|
| [Draft a Model](../draft-a-model.md) | a blueprint from a description of a process, with each assumed number marked, checked against queueing theory |
| [Tests](../what-to-ask.md#tests) | tests of the statistics with `desflow test`, with expected values taken from the request |
| [A Study](../what-to-ask.md#a-study) | replications with a confidence interval, and a comparison of designs with `desflow experiment` |
| [A Fitted Distribution](../what-to-ask.md#a-fitted-distribution) | a distribution fitted to measured times with `desflow fit`, loaded into the model |
| [Another Form](../what-to-ask.md#another-form) | the Builder and Low-level forms of a blueprint, which give the same records |
| [A Port of a SimPy Program](../what-to-ask.md#a-port-of-a-simpy-program) | a desflow model that does what a SimPy program does, compared with the program's output |
