# AI Agent Control

The server has tools for AI agents, such as Claude Code or one of your own. With them an agent finds the simulations, starts them, reads their state and changes their parameters while they run. The model says which parameters it may change and by how much. The tools use MCP, the Model Context Protocol, which is the standard for tools of an AI agent.

______________________________________________________________________

## Limits of the Agent

An agent chooses a simulation by its description, and changes only the parameters that the model lists. Both are in the `pattern` block, which stands in a blueprint:

**YAML:**

```yaml
pattern:
  description: Orders arrive at a shop and wait for a packer.
  tags: [shop, queue]
  adjustable:
    Shop.resources.packers.current_cap: {min: 1, max: 8, max_step: 2, unit: packers}
    Shop.service.packing.mean: {min: 20, max: 200, pace: 10 s, unit: seconds}
```

**Builder:**

The Builder has no method for this block. Keep the model with its block in a blueprint, and load that in `main.py`, where you can add to it in Python:

```python
"""A shop that an AI agent can run, change and be tested on, started from Python. The
file slow_orders.yaml beside it holds the model and the blocks for the agent."""

from pathlib import Path

from desflow import SimulationContext

app = SimulationContext.from_yaml(Path(__file__).parent / "slow_orders.yaml")
```

**Low-level:**

A low-level model cannot hold this block. Write the model as a blueprint, and call your own Python functions from it with [`!python`](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/yaml-blueprints/index.md).

| Key           | What it does                                                                                                                             |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `description` | what is simulated; the agent searches this text                                                                                          |
| `tags`        | more words to search for                                                                                                                 |
| `adjustable`  | the parameters that the agent may change, by their [path](https://jaehyeon.me/desflow/latest/run-live/change-values-live/#find-the-path) |
| `min`, `max`  | the smallest and the largest value                                                                                                       |
| `max_step`    | the most that one change moves the value                                                                                                 |
| `pace`        | the real time before the same parameter can be changed again, 1 second when left out                                                     |
| `unit`        | what the number counts, for the agent to read                                                                                            |

**`max_step` and `pace` hold for changes during a run.** When the agent starts a run, it may set any value between `min` and `max`.

`desflow check` reports a path or a limit that does not fit the model. `desflow run` ignores the block. A simulation without it can be found and started, and the agent can change nothing in it.

This shop is the one of [AI Agent Tests](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-ai-agent/index.md) too. Save `slow_orders.yaml` from [Full Files](#full-files), and upload it:

```bash
curl -u user:password -X PUT -F "files=@slow_orders.yaml;filename=main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/slow-orders
```

______________________________________________________________________

## Connect the Agent

Install the server with the `mcp` extra: `uv tool install "desflow[server,mcp]"`, or the same with `pip install`. The [image](https://jaehyeon.me/desflow/latest/server/docker/index.md) has it. The tools are then at `/mcp`, behind the same login as the pages. In Claude Code:

```bash
claude mcp add --transport http desflow-server http://127.0.0.1:8090/mcp \
  --header "Authorization: Basic $(printf 'user:password' | base64)"
```

**This gives the agent the server's login.** There is no second login with fewer rights. The limits hold for the tools only. An agent that can also run commands can use the login with the [Server REST API](https://jaehyeon.me/desflow/latest/server/api/index.md), where it may set any value and [upload code](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#access-from-other-machines). Give the login only to an agent that you trust with that. For any other agent, start a second server with its own work folder and password, and put only the simulations there that it may use.

Another agent needs the same address and header. Now ask it, for example, "Run slow-orders with three packers and with five, and say how the mean wait differs".

To let an agent change a run while it goes on, give it a simulation with a `factor` above 0. One with `factor: 0`, such as this shop, runs as fast as it can and is over before the agent can act.

______________________________________________________________________

## Tools and Rules

| Tool                                                | What it does                                                                                |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `search_patterns`, `describe_pattern`               | find a simulation, and read its parameters, their limits and the estimate of its bottleneck |
| `run_pattern`, `stop_run`, `list_runs`              | start a run with other values, stop it, and list the runs                                   |
| `list_parameters`, `get_parameter`, `set_parameter` | read and change the parameters of an active run                                             |
| `get_state`, `get_metrics`                          | read the queues, waits and use of each part, now and over time                              |
| `save_variant`, `create_pattern`                    | add a simulation, only when you [turn them on](#add-simulations-with-the-tools)             |

These rules hold for every call:

- A change outside the limits is refused, and the answer says which value is allowed.
- `set_parameter` needs a reason. The **Changes** tab of the run shows it with the mark `mcp`, and with the agent's login when the server has logins.
- The agent may stop every run, also one that a person or a schedule started. No setting prevents this.
- No tool takes code. A tool takes a model only when you turn that on.
- No tool gives a [secret](https://jaehyeon.me/desflow/latest/server/secrets/index.md) that you stored on the server. Where one would show, such as in the error of a run, the agent sees `***`. **A password that you exported before `desflow serve` is not hidden**, so store it as a secret instead.
- You can still set any value on the page of the run.

______________________________________________________________________

## Add Simulations with the Tools

`DESFLOW_MCP_CREATE=true` gives the agents of the server two more tools. Neither replaces a simulation: a name that is in use, or was deleted, is refused.

- **`save_variant`** saves a copy of a simulation under a new name with other values, within the limits of its `pattern` block. The copy keeps the comments and the limits. It changes a value only where the blueprint writes it as a plain number, so it refuses a default, and a model in `main.py`.
- **`create_pattern`** adds a simulation from a blueprint that the agent wrote. A mistake is refused with its line, so the agent can correct it and try again.

A blueprint can hold code, addresses and paths of files, so `create_pattern` accepts only the parts that describe a model. It refuses sinks, inputs, files, Python code, tags such as `!include`, and `${NAME}`. The server keeps the records of its runs as for every simulation.

A blueprint can still ask for more memory than the machine has, for example with very many arrivals. Limit the memory of the server's container, or of its [workers](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/index.md), before you turn the tools on.

______________________________________________________________________

## Related Tools

`desflow mcp` is a second set of tools. It runs the desflow commands on your own machine and needs no server. [MCP Server](https://jaehyeon.me/desflow/latest/ai/mcp-server/index.md) describes it.

To measure how well an agent finds and repairs a fault, see [AI Agent Tests](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-ai-agent/index.md).

______________________________________________________________________

## Full Files

Full files

**YAML:**

Upload it as `main.yaml`, as the command above does.

```yaml
# A shop that an AI agent can run, change and be tested on
simulation:
  sim_id: Shop
  factor: 0
  random_seed: 7
  logical_start_time: "2026-10-01 09:00"

arrivals:
  orders: {dist: exponential, rate: 0.05, spawn: pack_order}

services:
  packing: {dist: lognormal, mean: 40, std: 30}

resources:
  packers: {current_cap: 3, max_cap: 8}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload:
      order: {gen: sequence}

pattern:
  description: Orders arrive at a shop and wait for a packer.
  tags: [shop, queue]
  adjustable:
    Shop.resources.packers.current_cap: {min: 1, max: 8, max_step: 2, unit: packers}
    Shop.service.packing.mean: {min: 20, max: 200, pace: 10 s, unit: seconds}

evaluation:
  task: Orders have become slow. Say what is wrong, when it began, and fix it.
  no_fault: 0.2
  faults:
    slow_packing:
      steps:
        - {path: Shop.service.packing.mean, value: 90}
      at: {gen: uniform, low: 1 h, high: 4 h}
    fewer_packers:
      steps:
        - {path: Shop.resources.packers.current_cap, value: 1}
      at: {gen: uniform, low: 1 h, high: 4 h}
  goal: {measure: tasks.pack_order.wait_mean, max: 60}
  max_calls: 100
  idle: 30 min

run: {until: 8 h}
```

**Builder:**

```python
"""A shop that an AI agent can run, change and be tested on, started from Python. The
file slow_orders.yaml beside it holds the model and the blocks for the agent."""

from pathlib import Path

from desflow import SimulationContext

app = SimulationContext.from_yaml(Path(__file__).parent / "slow_orders.yaml")
```

```yaml
# A shop that an AI agent can run, change and be tested on
simulation:
  sim_id: Shop
  factor: 0
  random_seed: 7
  logical_start_time: "2026-10-01 09:00"

arrivals:
  orders: {dist: exponential, rate: 0.05, spawn: pack_order}

services:
  packing: {dist: lognormal, mean: 40, std: 30}

resources:
  packers: {current_cap: 3, max_cap: 8}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload:
      order: {gen: sequence}

pattern:
  description: Orders arrive at a shop and wait for a packer.
  tags: [shop, queue]
  adjustable:
    Shop.resources.packers.current_cap: {min: 1, max: 8, max_step: 2, unit: packers}
    Shop.service.packing.mean: {min: 20, max: 200, pace: 10 s, unit: seconds}

evaluation:
  task: Orders have become slow. Say what is wrong, when it began, and fix it.
  no_fault: 0.2
  faults:
    slow_packing:
      steps:
        - {path: Shop.service.packing.mean, value: 90}
      at: {gen: uniform, low: 1 h, high: 4 h}
    fewer_packers:
      steps:
        - {path: Shop.resources.packers.current_cap, value: 1}
      at: {gen: uniform, low: 1 h, high: 4 h}
  goal: {measure: tasks.pack_order.wait_mean, max: 60}
  max_calls: 100
  idle: 30 min

run: {until: 8 h}
```

**Low-level:**

The blocks for an agent stand in a blueprint, and a low-level program cannot load one.
