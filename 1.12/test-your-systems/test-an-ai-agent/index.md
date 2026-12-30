# AI Agent Tests

An evaluation tests whether an AI agent can find and repair a fault from measurements alone. The server puts a hidden fault into a simulation, gives the agent tools to read and change it, and compares the answer with the fault. Code computes the score, with no language model as a judge, and the same seed gives the same test again. The agent works with the tools of desflow, not with tools of its own. To train an agent on many such tests, see [AI Agent Training](https://jaehyeon.me/desflow/latest/test-your-systems/openenv-environment/index.md).

______________________________________________________________________

## Define the Faults

The `evaluation` block of a blueprint holds the task and the possible faults. This is the shop of [AI Agent Control](https://jaehyeon.me/desflow/latest/server/ai-agents/#limits-of-the-agent), which has three packers and packs an order in 40 seconds on average:

**YAML:**

```yaml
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
```

**Builder:**

The Builder has no method for this block, because each of its paths and measures is checked against the model that it stands in. Keep the model with its block in a blueprint, as in the YAML tab, and load that in `main.py`, where you can add to it in Python:

```python
"""A shop that an AI agent can run, change and be tested on, started from Python. The
file slow_orders.yaml beside it holds the model and the blocks for the agent."""

from pathlib import Path

from desflow import SimulationContext

app = SimulationContext.from_yaml(Path(__file__).parent / "slow_orders.yaml")
```

**Low-level:**

A low-level model cannot hold this block. Write the model as a blueprint, and call your own Python functions from it with [`!python`](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/yaml-blueprints/index.md).

| Key         | What it does                                                                                                                                                                                                                                                                                                                                                                           |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `task`      | the text that the agent gets                                                                                                                                                                                                                                                                                                                                                           |
| `faults`    | each fault by name, with the `steps` that it applies at the time `at`; `gen: uniform` draws the time between `low` and `high`                                                                                                                                                                                                                                                          |
| `no_fault`  | the share of the tests in which nothing is wrong                                                                                                                                                                                                                                                                                                                                       |
| `goal`      | a `measure`, one of the [statistic names](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/statistic-definitions/index.md), that has to be at most `max`, or at least `min`, after the agent's repair. It needs [`pattern.adjustable`](https://jaehyeon.me/desflow/latest/server/ai-agents/#limits-of-the-agent), because the agent can change only what is listed there |
| `until`     | how long the simulation lasts, when it is not the `until` of `run`                                                                                                                                                                                                                                                                                                                     |
| `max_calls` | how many calls the agent has, 200 when left out                                                                                                                                                                                                                                                                                                                                        |
| `idle`      | the real time without a call after which the test ends, 1 hour when left out                                                                                                                                                                                                                                                                                                           |

A step has the `path` and the `value` of a parameter, as a step of a [scenario](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/scenarios-and-incidents/#write-a-scenario) has. **The path ends with the name that the distribution uses, which is not always the one you wrote.** An `exponential` service has only a `.rate`, also when the model says `mean`. The rate is 1 divided by the mean, so a mean of 90 seconds is `{path: Shop.service.packing.rate, value: 0.0111}`. [Find the Path](https://jaehyeon.me/desflow/latest/run-live/change-values-live/#find-the-path) has the names, and `desflow check` refuses a path that does not exist.

Tests without a fault are needed: without them, an agent that always reports a fault scores well.

______________________________________________________________________

## Run a Test

Three things come first:

1. Install the server with the `mcp` extra: `uv tool install "desflow[server,mcp]"`, or the same with `pip install`.
1. Start it with `desflow serve`.
1. Save `slow_orders.yaml` from [Full Files](#full-files), and upload it as `slow-orders`. For a model of your own, run `desflow check` first.

**YAML:**

```bash
curl -u user:password -X PUT -F "files=@slow_orders.yaml;filename=main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/slow-orders
```

**Builder:**

Upload the `main.py` of the Builder tab above together with the blueprint:

```bash
curl -u user:password -X PUT -F "files=@main.py" -F "files=@slow_orders.yaml" \
  http://127.0.0.1:8090/api/v1/sims/slow-orders
```

**Low-level:**

Upload the blueprint, as in the YAML tab, because only a blueprint holds the block above.

### Connect an Assistant

To test an assistant such as Claude Code, start one test and give the assistant its address and its token:

```bash
curl -u user:password --json '{"simulation": "slow-orders", "seed": 1}' \
  http://127.0.0.1:8090/api/v1/evaluations
```

The answer holds the `evaluation_id` and the `token`, which is not shown again. Set them as `EVALUATION_ID` and `TOKEN` in your shell, then connect the assistant:

```bash
claude mcp add --transport http shop-test \
  http://127.0.0.1:8090/evaluations/$EVALUATION_ID/mcp \
  --header "Authorization: Bearer $TOKEN"
```

Then ask it to call `get_task` and do what it says.

### Score an Agent from a Program

This program tests an agent that you wrote. It starts a test for each seed, runs the agent, and prints the scores. Save `score_agent.py` from [Full Files](#full-files), and put your agent in place of `run_agent(call, tools)`:

- `call` calls a tool, for example `await call("advance", time="15 min")`.
- `tools` is the list that a language model needs to choose from.

The agent in the file is a rule of a few lines, so the program works as it is. Run it for four seeds. The server needs a few seconds to read an upload, and answers `409` until then, so the program asks again. It needs the packages `mcp` and `httpx2`, which the `mcp` extra installs:

```bash
python score_agent.py 4
```

```text
seed 1: slow_packing, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 2: none, score 1.0, {'fault': 1.0}
seed 3: fewer_packers, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 4: fewer_packers, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
```

If desflow is a uv tool, its packages are not in your Python. Then run the program with `uv run --no-project --with "desflow[mcp]" score_agent.py 4`.

The rule finds every fault, because each of the two shows directly in one reading.

To upload a model, start a test and read its score from a terminal, without a program, see [`desflow remote`](https://jaehyeon.me/desflow/latest/server/from-a-terminal/index.md).

### Example: Two Label Printers

In this blueprint, one of two printers begins to smudge its labels. Only the records show which one, because each smudged label is printed again. The step changes one entry of a variable. The extra printing keeps the packers busy for about 70% of the time. The goal is between 30% and 60%, so the agent has to add packers, but not too many. Save `smudged_labels.yaml` from [Full Files](#full-files) and upload it in the same way, under a name of its own:

```yaml
evaluation:
  task: Customers wait longer for their parcels. Say which printer is at fault, if any.
  until: 8 h
  no_fault: 0.2
  faults:
    left_printer:
      steps:
        - {path: Shop.variables.smudged, key: left, value: 0.6}
      at: {gen: uniform, low: 1 h, high: 4 h}
    right_printer:
      steps:
        - {path: Shop.variables.smudged, key: right, value: 0.6}
      at: {gen: uniform, low: 1 h, high: 4 h}
  goal: {measure: resources.packers.utilization_avg, min: 30, max: 60}
```

______________________________________________________________________

## Tools of the Agent

The simulation is paused between the calls. `advance` runs it for a time, and the other tools read it at the time at which it is paused, so a slow agent has no disadvantage:

| Tool                                                | What it does                                                                                                                                              |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `get_task`                                          | the task, the names of the possible faults, the goal and the calls that are left                                                                          |
| `advance`                                           | runs the simulation on, for example for `15 min`, and gives the readings after it                                                                         |
| `get_state`, `get_metrics`, `get_records`           | the readings of each part, the readings over time, and the last events                                                                                    |
| `list_parameters`, `get_parameter`, `set_parameter` | the parameters in `adjustable`, within their limits. In a test, `set_parameter` needs no reason, and `max_step` counts from the value that the agent sees |
| `submit_answer`                                     | says which fault it is and when it began, once; this ends the agent's access. `began_at` is in seconds from the start of the simulation, as `sim_ts` is   |

A call waits for the simulation for 20 seconds at most. When the simulation needs longer, the answer has only a `status` that says so. The agent then calls `advance` again, which waits for it and adds no time.

Each call counts towards `max_calls`, also one that is refused, but not one whose answer only says that the simulation is still running. `get_metrics` without names gives only the list of names.

The agent does not see the fault, the seed, the model or its files. A parameter shows the value of the start or the agent's own last one, because the present one would show the fault. A measured value can still show a fault directly, as the capacity of the packers does here.

An evaluation has no sinks and no ingress, so it writes to no topic or table, whatever the model says. A [decision](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/external-decisions/index.md) that a program over Kafka would make gets its `default`.

______________________________________________________________________

## Score

A wrong fault scores 0. Otherwise the score is the mean of the parts that apply, each 0 or 1. When nothing was planted, only `fault` applies:

| Part       | It is 1 when                                                                                                                             |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `fault`    | the agent named the planted fault, or `none` when there was none                                                                         |
| `began_at` | the time it gave is within 10% of the length of the simulation                                                                           |
| `goal`     | the measure met the goal in the rest of the simulation. Its statistics start again at the answer, so what happened before does not count |

A late repair can miss the goal: a queue that has grown for hours takes hours to clear, and the orders in it still wait. The agent has to make its changes before the answer, because the simulation then runs to its end.

The API keeps each test with the answer, the score and every call that the agent made:

```bash
curl -u user:password http://127.0.0.1:8090/api/v1/evaluations/$EVALUATION_ID
```

A test is also a run, so **Runs** lists it. Only the agent can change it. Its **Changes** tab shows the planted fault, with the source `scenario`, and what the agent did:

The `status` is `waiting to start` or `open` until the agent has answered, and then `answered`. A test is `expired`, with a score of 0, when the agent used all its calls or was silent for too long. It is `void`, without a score, when the run ended for another reason, such as a restart of the server or **Stop** on its page, or when one `advance` took longer than 30 minutes of real time.

______________________________________________________________________

## Isolate the Agent

- **Give the agent only the token.** It opens the tools of one test and nothing else. The login of the server shows the model, its scenario and the planted fault.
- **Change the default password** when the agent can send requests from the same machine. The answer that starts a test holds a warning when the server has no login or the default password.
- **Run the agent as another user** than the server when it can read files, because the model is in the server's work folder.
- **Use many seeds.** One test says little: with two faults, a guess is right in about four of ten tests.

______________________________________________________________________

## Full Files

Define the Faults, and Run a Test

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

Example: Two Label Printers

```yaml
# A test of an AI agent whose fault shows in the records only: one of two printers
# begins to smudge its labels, and each smudged label is printed again
simulation:
  sim_id: Shop
  factor: 0
  random_seed: 7
  logical_start_time: "2026-10-01 09:00"

variables:
  # The share of labels that each printer smudges
  smudged: {left: 0.02, right: 0.02}

arrivals:
  orders: {dist: exponential, rate: 0.05, spawn: print_label}

services:
  printing: {dist: lognormal, mean: 20, std: 5}

resources:
  packers: {current_cap: 2, max_cap: 6}

tasks:
  print_label:
    service: printing
    resource: packers
    vars:
      printer: {gen: one_of, choices: [left, right]}
      luck: {gen: uniform, low: 0, high: 1}
    payload:
      printer: {gen: var, name: printer}
    next:
      when:
        - condition: "luck < registry['Shop.variables.smudged'][printer]"
          task: print_label
      default: ship
  ship:
    payload: {status: shipped}

pattern:
  description: Packers print a label for each order on one of two printers.
  adjustable:
    Shop.resources.packers.current_cap: {min: 1, max: 6}

evaluation:
  task: Customers wait longer for their parcels. Say which printer is at fault, if any.
  until: 8 h
  no_fault: 0.2
  faults:
    left_printer:
      steps:
        - {path: Shop.variables.smudged, key: left, value: 0.6}
      at: {gen: uniform, low: 1 h, high: 4 h}
    right_printer:
      steps:
        - {path: Shop.variables.smudged, key: right, value: 0.6}
      at: {gen: uniform, low: 1 h, high: 4 h}
  goal: {measure: resources.packers.utilization_avg, min: 30, max: 60}

run: {until: 8 h}
```

Score an Agent from a Program

```python
"""Tests an agent on the shop with one hidden fault for each seed, and prints its scores.

The agent here is a rule of a few lines, so the scores show how a test works. Put the
calls of your own agent in place of `run_agent`.
"""

import asyncio
import sys

import httpx2
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

SERVER = "http://127.0.0.1:8090"
LOGIN = ("user", "password")
PACKERS = "Shop.resources.packers.current_cap"
PACKING = "Shop.service.packing.mean"


async def run_agent(call, tools):
    """Reads the shop every 15 minutes until it finds a fault, repairs it and answers.

    Args:
        call: Calls a tool by its name, and gives its answer.
        tools: The tools, each with its `name`, `description` and `input_schema`. A
            language model needs them to choose a call. This rule does not.
    """
    finished, total = 0, 0.0  # the orders so far, and the seconds spent packing them
    while True:
        seen = await call("advance", time="15 min")
        while "readings" not in seen:  # the simulation needs longer than a call waits
            seen = await call("advance", time="15 min")
        readings, now = seen["readings"], seen["sim_ts"]
        count = readings["tasks.pack_order.finished"]
        seconds = readings["tasks.pack_order.service_mean"] * count
        packing = (seconds - total) / max(1, count - finished)
        finished, total = count, seconds
        if readings["resources.packers.capacity"] < 3:
            await call("set_parameter", path=PACKERS, value=5)
            return await call("submit_answer", fault="fewer_packers", began_at=now)
        if packing > 60:
            await call("set_parameter", path=PACKING, value=40)
            return await call("submit_answer", fault="slow_packing", began_at=now)
        if seen["status"] == "ended":
            return await call("submit_answer", fault="none")


async def score(seed):
    """Starts a test, lets the agent work, and gives the test with its score.

    Args:
        seed: The seed, which decides the fault and its time.
    """
    async with httpx2.AsyncClient(base_url=SERVER, auth=LOGIN) as api:
        body = {"simulation": "slow-orders", "seed": seed}
        answer = await api.post("/api/v1/evaluations", json=body)
        while answer.status_code == 409:  # the server still reads the upload
            await asyncio.sleep(0.5)
            answer = await api.post("/api/v1/evaluations", json=body)
        answer.raise_for_status()
        started = answer.json()

        token = {"Authorization": f"Bearer {started['token']}"}
        async with httpx2.AsyncClient(headers=token, timeout=60) as web:
            address = SERVER + started["path"]
            async with Client(streamable_http_client(address, http_client=web)) as mcp:

                async def call(tool, **given):
                    answer = await mcp.call_tool(tool, given)
                    if answer.is_error:
                        raise RuntimeError(answer.content[0].text)
                    return answer.structured_content

                await run_agent(call, (await mcp.list_tools()).tools)

        while True:
            path = f"/api/v1/evaluations/{started['evaluation_id']}"
            found = (await api.get(path)).json()
            if found["score"] is not None or found["status"] == "void":
                return found
            await asyncio.sleep(0.2)


for seed in range(1, int(sys.argv[1]) + 1):
    found = asyncio.run(score(seed))
    print(f"seed {seed}: {found['fault']}, score {found['score']}, {found['parts']}")
```
