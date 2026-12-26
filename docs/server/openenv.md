# Train an Agent with OpenEnv

An agent can learn from many tries, when each try gives it a reward (reinforcement learning). [OpenEnv](https://github.com/openenv/OpenEnv) is an open format for such environments. The folder [`examples/openenv`](https://github.com/jaehyeon-kim/desflow/tree/main/examples/openenv) turns the tests of [Test an AI Agent](test-an-agent.md) into one:

| In OpenEnv | Here |
|---|---|
| reset with a seed | starts a test with that seed, so the same seed gives the same fault |
| action | one call of a tool, such as `advance` or `set_parameter` |
| observation | the answer of the tool |
| reward | the score of the test, from 0 to 1, at the step that submits the answer; 0 at every other step |
| end | after `submit_answer`, or when the agent has used all its calls |

This page plays one episode by hand. For the training itself, connect a trainer that knows OpenEnv to the same address. There is no environment for Gymnasium.

---

## Start the Environment

Get the folder with a clone of the repository. Start the server and upload `slow-orders`, as in [Run a Test](test-an-agent.md#run-a-test). Then start the environment:

```bash title="docs/snippets/server/commands.sh:openenv-start"
git clone https://github.com/jaehyeon-kim/desflow
cd desflow/examples/openenv
uv run uvicorn app:app --port 8000
```

The clone holds the newest version. If your server has another one, check out its tag first, such as `git checkout v1.8.0`.

The environment looks for the server at `http://127.0.0.1:8090`. For another one, set `DESFLOW_URL`, `DESFLOW_USER` and `DESFLOW_PASSWORD` in this terminal before the last line. `DESFLOW_SIMULATION` names another simulation that has an `evaluation` block.

Up to four episodes can run at the same time. For more, raise `max_concurrent_envs` in `app.py`.

---

## Play One Episode

This program, `play.py` in the same folder, plays one. It waits 15 minutes and answers that nothing is wrong:

```python title="examples/openenv/play.py"
"""Plays one episode of the environment that app.py serves on port 8000."""

from openenv.core.env_server.mcp_types import CallToolAction
from openenv.core.mcp_client import MCPToolClient

with MCPToolClient(base_url="http://127.0.0.1:8000").sync() as shop:
    shop.reset(seed=2)
    shop.step(CallToolAction(tool_name="advance", arguments={"time": "15 min"}))
    answer = CallToolAction(tool_name="submit_answer", arguments={"fault": "none"})
    last = shop.step(answer)
    print(last.reward, last.done)
```

Run it in a second terminal, in the folder `examples/openenv`:

```bash title="docs/snippets/server/commands.sh:openenv-play"
uv run python play.py
```

```text
1.0 True
```

Seed 2 plants no fault, so the answer is right.
