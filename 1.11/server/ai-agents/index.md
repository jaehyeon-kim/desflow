# AI Agents

An AI agent, such as Claude Code or one of your own, can find the simulations on the server, start them, read how they go and change them while they run. You decide in the model what it may change and by how much. It uses the server's MCP tools: MCP, the Model Context Protocol, is the standard an agent uses to find and call tools.

______________________________________________________________________

## Say What It May Change

An agent chooses a simulation by its description, and changes only the parameters that the model lists. Both are in the `pattern` block of the blueprint:

```yaml
pattern:
  description: Orders arrive at a shop and wait for a packer.
  tags: [shop, queue]
  adjustable:
    Shop.resources.packers.current_cap: {min: 1, max: 8, max_step: 2, unit: packers}
    Shop.service.packing.mean: {min: 20, max: 200, pace: 10 s, unit: seconds}
```

| Key           | What it does                                                                                                                           |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `description` | says what is simulated; the agent searches this text                                                                                   |
| `tags`        | more words to search for                                                                                                               |
| `adjustable`  | the parameters that the agent may change, by their [path](https://jaehyeon.me/desflow/latest/reference/records-and-telemetry/index.md) |
| `min`, `max`  | the smallest and the largest value                                                                                                     |
| `max_step`    | the most that one change moves the value                                                                                               |
| `pace`        | the real time before the same parameter can be changed again, 1 second when left out                                                   |
| `unit`        | what the number counts, for the agent to read                                                                                          |

`desflow check` reports a path or a limit that does not fit the model. `desflow run` ignores the block. A simulation without it can be found and started, and the agent can change nothing in it. A `main.py` has the block when it loads a blueprint that has it.

This shop is the one of the next page too. Download the whole file, [`slow_orders.yaml`](https://github.com/jaehyeon-kim/desflow/blob/v1.11.0/docs/snippets/yaml/slow_orders.yaml), and upload it:

```bash
curl -u user:password -X PUT -F "files=@slow_orders.yaml;filename=main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/slow-orders
```

______________________________________________________________________

## Connect the Agent

Install the server with the `mcp` extra, `pip install "desflow[server,mcp]>=1.8"`. The [image](https://jaehyeon.me/desflow/latest/server/docker/index.md) has it. The tools are then at `/mcp`, behind the same login as the pages. In Claude Code:

```bash
claude mcp add --transport http desflow-server http://127.0.0.1:8090/mcp \
  --header "Authorization: Basic $(printf 'user:password' | base64)"
```

Another agent needs the same address and header. Now ask it, for example, "Run slow-orders with three packers and with five, and say how the mean wait differs".

To let an agent change a run while it goes on, give it a simulation with a `factor` above 0. One with `factor: 0`, such as this shop, runs as fast as it can and is over before the agent can act.

______________________________________________________________________

## What the Tools Do

| Tool                                                | What it does                                                                                |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `search_patterns`, `describe_pattern`               | find a simulation, and read its parameters, their limits and the estimate of its bottleneck |
| `run_pattern`, `stop_run`, `list_runs`              | start a run with other values, stop it, and list the runs                                   |
| `list_parameters`, `get_parameter`, `set_parameter` | read and change the parameters of an active run                                             |
| `get_state`, `get_metrics`                          | read the queues, waits and use of each part, now and over time                              |

These rules hold for every call:

- A change outside the limits is refused, and the answer says which value is allowed.
- `set_parameter` needs a reason. The **Changes** tab of the run shows it, with the agent's login and `(mcp)`.
- No tool takes a model or code, so an agent cannot add either.
- The limits hold for the tools only. You can still set any value on the page of the run.

`desflow mcp` is another set of tools, which runs the desflow commands on your own machine and needs no server. [MCP Server](https://jaehyeon.me/desflow/latest/ai/mcp-server/index.md) shows it.

The tools limit an agent that uses them. An agent that can also run commands on your machine has the login that you gave it, and can call the [REST API](https://jaehyeon.me/desflow/latest/server/api/index.md) with it.

To find out how well an agent does before it looks after anything real, [test it](https://jaehyeon.me/desflow/latest/server/test-an-agent/index.md).
