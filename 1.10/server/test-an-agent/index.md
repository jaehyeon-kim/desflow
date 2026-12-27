# Test an AI Agent

Can an agent find what is wrong in a system that you know only from its measurements, and mend it? The server can test that. It hides a fault in a simulation, lets the agent look and act, and scores the answer against what really happened. The score is worked out by code, with no language model as a judge, and the same seed gives the same test again.

______________________________________________________________________

## Describe What Can Go Wrong

The `evaluation` block of a blueprint holds the task and the possible faults. This is the shop of [AI Agents](https://jaehyeon.me/desflow/latest/server/ai-agents/#say-what-it-may-change), which has three packers and packs an order in 40 seconds on average:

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

| Key         | What it does                                                                                                                  |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `task`      | the text that the agent gets                                                                                                  |
| `faults`    | each fault by name, with the `steps` that it applies at the time `at`; `gen: uniform` draws the time between `low` and `high` |
| `no_fault`  | the share of the tests in which nothing is wrong                                                                              |
| `goal`      | a `measure` that has to be at most `max`, or at least `min`, after the agent's repair                                         |
| `until`     | how long the simulation lasts, when it is not the `until` of `run`                                                            |
| `max_calls` | how many calls the agent has, 200 when left out                                                                               |
| `idle`      | the real time without a call after which the test ends, 1 hour when left out                                                  |

A step has the `path` and the `value` of a parameter, as a step of a [scenario](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/live-parameters/#script-an-experiment) has. Tests without a fault matter: an agent that always reports a problem would score well otherwise.

______________________________________________________________________

## Run a Test

The server needs the `mcp` extra, as [Connect the Agent](https://jaehyeon.me/desflow/latest/server/ai-agents/#connect-the-agent) shows.

This program starts a test for each seed, lets an agent work on it, and prints the scores. The agent here is a rule of a few lines. Put the calls of your own in place of `look_after`:

```python
"""Tests an agent on the shop with one hidden fault for each seed, and prints its scores.

The agent here is a rule of a few lines, so the scores show how a test works. Put the
calls of your own agent in place of `look_after`.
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


async def look_after(call):
    """Looks at the shop every 15 minutes until something is wrong, mends it and answers.

    Args:
        call: Calls a tool by its name, and gives its answer.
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
        started = (await api.post("/api/v1/evaluations", json=body)).json()

        token = {"Authorization": f"Bearer {started['token']}"}
        async with httpx2.AsyncClient(headers=token, timeout=60) as web:
            address = SERVER + started["path"]
            async with Client(streamable_http_client(address, http_client=web)) as mcp:

                async def call(tool, **given):
                    answer = await mcp.call_tool(tool, given)
                    if answer.is_error:
                        raise RuntimeError(answer.content[0].text)
                    return answer.structured_content

                await look_after(call)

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

[Upload the shop](https://jaehyeon.me/desflow/latest/server/ai-agents/#say-what-it-may-change) as `slow-orders`, save the program as `score_agent.py`, and run it for four seeds. It needs the packages `mcp` and `httpx2`, which the `mcp` extra installs:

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

The rule finds every fault, because each of the two shows at once in one reading.

### Plant a Harder Fault

This test is harder. One of two printers begins to smudge its labels, and only the records show which one, because each smudged label is printed again. The step changes one entry of a variable. The extra printing keeps the clerks busy for about 70% of the time. The goal is between 30% and 60%, so the agent has to add clerks, but not too many. The whole file is [`smudged_labels.yaml`](https://github.com/jaehyeon-kim/desflow/blob/v1.10.0/docs/snippets/yaml/smudged_labels.yaml), which you upload in the same way, under a name of its own:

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
  goal: {measure: resources.clerks.utilization_avg, min: 30, max: 60}
```

### Test an Assistant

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

______________________________________________________________________

## What the Agent Sees

The simulation stands still between the calls. `advance` lets it run on for a time, and the other tools show it at the time at which it stands, so a slow agent has no disadvantage:

| Tool                                                | What it does                                                                      |
| --------------------------------------------------- | --------------------------------------------------------------------------------- |
| `get_task`                                          | the task, the names of the possible faults, the goal and the calls that are left  |
| `advance`                                           | runs the simulation on, for example for `15 min`, and gives the readings after it |
| `get_state`, `get_metrics`, `get_records`           | the readings of each part, the readings over time, and the last events            |
| `list_parameters`, `get_parameter`, `set_parameter` | the parameters in `adjustable`, within their limits                               |
| `submit_answer`                                     | says which fault it is and when it began, once; this ends the agent's access      |

A call waits for the simulation for 20 seconds at most. When the simulation needs longer, the answer has only a `status` that says so. The agent then calls `advance` again, which waits for it and adds no time.

The agent does not see the fault, the seed, the model or its files. A parameter shows the value of the start or the agent's own last one, because the present one would show the fault. A measured value can still show a fault directly, as the capacity of the packers does here.

An evaluation has no sinks and no ingress, so it writes to no topic or table, whatever the model says. A [decision](https://jaehyeon.me/desflow/latest/user-guide/tasks-and-processes/decisions/index.md) that a program over Kafka would make gets its `default`. `pace` does not apply, because real time does not matter.

______________________________________________________________________

## Read the Score

A wrong fault scores 0. Otherwise the score is the mean of the parts that apply, each 0 or 1:

| Part       | It is 1 when                                                             |
| ---------- | ------------------------------------------------------------------------ |
| `fault`    | the agent named the planted fault, or `none` when there was none         |
| `began_at` | the time it gave is within 10% of the length of the simulation           |
| `goal`     | the measure met the goal in the rest of the simulation, after the answer |

The goal makes the agent act early: a queue that has grown for hours takes hours to clear, and the orders in it still wait. An agent makes its changes before the answer, because the simulation then runs to its end.

The API keeps each test with the answer, the score and every call that the agent made:

```bash
curl -u user:password http://127.0.0.1:8090/api/v1/evaluations/$EVALUATION_ID
```

A test is also a run, so **Runs** lists it. Only the agent can change it.

The `status` is `waiting to start` or `open` until the agent has answered, and then `answered`. A test is `expired`, with a score of 0, when the agent used all its calls or was silent for too long. It is `void`, without a score, when the run ended for another reason, such as a restart of the server or **Stop** on its page.

______________________________________________________________________

## Keep the Test Fair

- **Give the agent only the token.** It opens the tools of one test and nothing else. The login of the server shows the model, its scenario and the planted fault.
- **Change the default password** when the agent can send requests from the same machine. The answer that starts a test holds a warning when the server has no login or the default password.
- **Run the agent as another user** than the server when it can read files, because the model is in the server's work folder.
- **Use many seeds.** One test says little: with two faults, a guess is right in about four of ten tests.

The tests of [OpenEnv](https://github.com/openenv/OpenEnv), an open format for environments in which agents are trained and tested, can use the same simulation. [`examples/openenv`](https://github.com/jaehyeon-kim/desflow/tree/v1.10.0/examples/openenv) shows how.
