# AI Agent Training

This page is for those who train an AI agent. To test a finished agent, you need only [AI Agent Tests](test-an-ai-agent.md).

A training program lets an agent try the same kind of task many times and gives it a reward for each attempt. The agent learns what brings a high reward. Here the task is to find and repair a hidden fault in a simulated shop, and the reward is the score of the attempt, from 0 to 1.

[OpenEnv](https://github.com/openenv/OpenEnv) is an open format in which training programs reach such tasks. The folder [`examples/openenv`](https://github.com/jaehyeon-kim/desflow/tree/main/examples/openenv) offers the shop in this format. In its words:

| Word | Here |
|---|---|
| episode | one attempt: a new run of the shop with its own hidden fault |
| reset | starts an episode. The seed decides the fault, so the same seed gives the same episode |
| action | one call of a tool, such as `advance` or `set_parameter`. [Tools of the Agent](test-an-ai-agent.md#tools-of-the-agent) lists them |
| observation | the answer of the tool |
| reward | 0 at each step, and the [score](test-an-ai-agent.md#score) at the step that submits the answer |
| end | after `submit_answer`, or when the agent has used all its calls |

---

## Start the Environment

The environment is a small web server between the training program and the desflow server, which runs the shop:

1. Start the desflow server and upload `slow-orders`, as in [Run a Test](test-an-ai-agent.md#run-a-test).
2. Clone the repository to get the folder, and start the environment in it:

    ```bash title="docs/snippets/server/commands.sh:openenv-start"
    git clone https://github.com/jaehyeon-kim/desflow
    cd desflow/examples/openenv
    uv run uvicorn app:app --port 8000
    ```

The clone holds the newest version. If your server has another one, check out its tag first, such as `git checkout v1.13.0`.

The environment looks for the server at `http://127.0.0.1:8090`. For another one, set `DESFLOW_URL`, `DESFLOW_USER` and `DESFLOW_PASSWORD` in this terminal before the last line. `DESFLOW_SIMULATION` names another simulation that has an `evaluation` block.

Up to four episodes can run at the same time. For more, raise `max_concurrent_envs` in `app.py`.

---

## Play One Episode

`play.py` holds a simple agent. It reads the shop every 15 minutes and knows two signs of a fault: fewer than three packers, or orders that take longer to pack than `slow_above` seconds. When it sees one, it repairs it and answers:

```python title="examples/openenv/play.py:agent"
shop.reset(seed=seed)
orders, total = 0, 0.0  # the orders so far, and the seconds spent packing them
while True:
    _, said = step("advance", time="15 min")
    if "readings" not in said:  # the simulation needs longer than a call waits
        continue
    readings, now = said["readings"], said["sim_ts"]
    count = readings["tasks.pack_order.finished"]
    seconds = readings["tasks.pack_order.service_mean"] * count
    packing = (seconds - total) / max(1, count - orders)
    orders, total = count, seconds
    if readings["resources.packers.capacity"] < 3:
        step("set_parameter", path=PACKERS, value=5)
        answer = {"fault": "fewer_packers", "began_at": now}
    elif packing > slow_above:
        step("set_parameter", path=PACKING, value=40)
        answer = {"fault": "slow_packing", "began_at": now}
    elif said["status"] == "ended":
        answer = {"fault": "none"}
    else:
        continue
    last, _ = step("submit_answer", **answer)
    return last.reward
```

Play the episode with seed 3 in a second terminal, in the same folder:

```bash title="docs/snippets/server/commands.sh:openenv-play"
uv run python play.py 3
```

Each action is followed by what the agent sees and by its reward. The first seven steps look alike and are left out here:

```text
advance {'time': '15 min'}
    packers: 3, mean wait: 9 s
    reward: 0.0, end: False
advance {'time': '15 min'}
    packers: 1, mean wait: 8 s
    reward: 0.0, end: False
set_parameter {'path': 'Shop.resources.packers.current_cap', 'value': 5}
    reward: 0.0, end: False
submit_answer {'fault': 'fewer_packers', 'began_at': 8100.0}
    reward: 1.0, end: True
```

After 2 hours and 15 minutes the shop has one packer in place of three. The agent sets five, and names the fault and its time. The reward is 1.0, because the fault, the time and the repair are all right. Seed 1 hides slow packing, and seed 2 hides nothing.

---

## Train the Agent

The agent has one setting, `slow_above`: from how many seconds does packing count as slow? Packing takes 40 seconds on average, and 90 with the fault. `train.py` does not know that. It plays eight episodes with each of five values and keeps the one with the highest mean reward. Then it plays eight new episodes, because an agent has to work on faults that it was not trained on:

```python title="examples/openenv/train.py"
"""Trains the agent of play.py: it learns from rewards when packing counts as slow."""

from openenv.core.mcp_client import MCPToolClient

from play import ENVIRONMENT, play

TRAINING, NEW = range(1, 9), range(101, 109)


def mean_reward(shop, seeds, slow_above):
    """The mean reward of the agent over one episode for each seed."""
    return sum(play(shop, seed, slow_above) for seed in seeds) / len(seeds)


with MCPToolClient(base_url=ENVIRONMENT).sync() as shop:
    rewards = {}
    for slow_above in (30, 45, 60, 90, 120):
        rewards[slow_above] = mean_reward(shop, TRAINING, slow_above)
        print(f"slow above {slow_above} s: mean reward {rewards[slow_above]:.2f}")
    best = max(rewards, key=rewards.get)
    print(
        f"learned: {best} s, mean reward {mean_reward(shop, NEW, best):.2f} on new seeds"
    )
```

```bash title="docs/snippets/server/commands.sh:openenv-train"
uv run python train.py
```

It takes about a minute and a half:

```text
slow above 30 s: mean reward 0.08
slow above 45 s: mean reward 0.25
slow above 60 s: mean reward 1.00
slow above 90 s: mean reward 1.00
slow above 120 s: mean reward 0.75
learned: 60 s, mean reward 0.96 on new seeds
```

With 30 or 45 seconds, the agent calls normal packing slow. With 120 seconds, it misses slow packing in some episodes.

A language model is trained in the same way: many episodes, and a change after each group of them towards what brought more reward. The training program makes that change. [TRL](https://huggingface.co/docs/trl/en/openenv) is one that works with OpenEnv: its `GRPOTrainer` takes a class of yours whose methods call the tools, as `step` in `play.py` does.

---

## Full Files

??? example "Full files"

    ```python title="examples/openenv/app.py"
    """The web application of the environment: `uvicorn app:app --port 8000`."""

    from openenv.core.env_server.http_server import create_app
    from openenv.core.env_server.mcp_types import CallToolAction, CallToolObservation

    from environment import DesflowEnvironment

    app = create_app(
        DesflowEnvironment,
        CallToolAction,
        CallToolObservation,
        env_name="desflow_shop",
        max_concurrent_envs=4,
    )
    ```

    ```python title="examples/openenv/environment.py"
    """The evaluations of a desflow server as an OpenEnv environment.

    An episode is one evaluation: `reset` starts it with a seed, each step calls one tool of the
    server, and the step that submits an answer ends the episode with the score as its reward.
    """

    import asyncio
    import os
    import uuid
    from typing import Any, Dict, Optional

    import httpx
    from fastmcp import Client, FastMCP
    from fastmcp.client.transports import StreamableHttpTransport
    from openenv.core.env_server.mcp_environment import MCPEnvironment
    from openenv.core.env_server.mcp_types import CallToolAction
    from openenv.core.env_server.types import Action, Observation, State

    SERVER = os.environ.get("DESFLOW_URL", "http://127.0.0.1:8090")
    LOGIN = (
        os.environ.get("DESFLOW_USER", "user"),
        os.environ.get("DESFLOW_PASSWORD", "password"),
    )
    SIMULATION = os.environ.get("DESFLOW_SIMULATION", "slow-orders")
    # The run goes on to its end after the answer, and then the score is there
    SCORED_WITHIN = 60.0


    class DesflowEnvironment(MCPEnvironment):
        """One evaluation of an agent on a desflow server."""

        SUPPORTS_CONCURRENT_SESSIONS = True

        def __init__(self) -> None:
            self._state = State(episode_id=None, step_count=0)
            self._evaluation: Dict[str, Any] = {}
            super().__init__(self._tools())

        def _tools(self) -> FastMCP:
            """The tools of the server. They are listed here because an agent may ask for
            them before an episode begins, and the server has them for an evaluation only."""
            tools, call = FastMCP("desflow"), self._call

            @tools.tool
            async def get_task() -> dict:
                """Gives the task, the names of the possible faults, how long the simulation
                lasts, the goal, and how many calls are left."""
                return await call("get_task")

            @tools.tool
            async def advance(time: str) -> dict:
                """Lets the simulation run on for a time, such as '10 min', and gives the
                readings after it."""
                return await call("advance", time=time)

            @tools.tool
            async def list_parameters() -> dict:
                """Lists the parameters that you can change, with their limits."""
                return await call("list_parameters")

            @tools.tool
            async def get_parameter(path: str) -> dict:
                """Gives the value of a parameter at the start, or the last one you set."""
                return await call("get_parameter", path=path)

            @tools.tool
            async def set_parameter(path: str, value: Any) -> dict:
                """Changes a parameter within its limits."""
                return await call("set_parameter", path=path, value=value)

            @tools.tool
            async def get_state(name: Optional[str] = None) -> dict:
                """Shows the latest readings of each part, or of the part with this name."""
                return await call("get_state", name=name)

            @tools.tool
            async def get_metrics(names: Optional[list[str]] = None) -> dict:
                """Gives readings over time. Without names it lists the names."""
                return await call("get_metrics", names=names)

            @tools.tool
            async def get_records(limit: int = 20) -> dict:
                """Gives the last events that the simulation published, oldest first."""
                return await call("get_records", limit=limit)

            @tools.tool
            async def submit_answer(fault: str, began_at: Any = None) -> dict:
                """Says what is wrong and when it began, or `none`. It ends the episode."""
                return await call("submit_answer", fault=fault, began_at=began_at)

            return tools

        async def _call(self, tool: str, **given: Any) -> Any:
            """Calls a tool of the evaluation on the desflow server."""
            if not self._evaluation:
                raise RuntimeError("reset starts the episode")
            transport = StreamableHttpTransport(
                SERVER + self._evaluation["path"],
                headers={"Authorization": f"Bearer {self._evaluation['token']}"},
            )
            arguments = {name: value for name, value in given.items() if value is not None}
            async with Client(transport) as client:
                return (await client.call_tool(tool, arguments)).structured_content

        def reset(
            self,
            seed: Optional[int] = None,
            episode_id: Optional[str] = None,
            **kwargs: Any,
        ) -> Observation:
            self._leave()
            body: Dict[str, Any] = {"simulation": SIMULATION}
            if seed is not None:
                body["seed"] = seed
            answer = httpx.post(f"{SERVER}/api/v1/evaluations", json=body, auth=LOGIN)
            answer.raise_for_status()
            self._evaluation = answer.json()
            self._state = State(episode_id=episode_id or str(uuid.uuid4()), step_count=0)
            return Observation(done=False, reward=0.0)

        def close(self) -> None:
            self._leave()
            super().close()

        def _leave(self) -> None:
            """Stops the run of an episode that was not finished, so it holds no place on
            the server."""
            if self._evaluation:
                run = f"{SERVER}/api/v1/runs/{self._evaluation['evaluation_id']}"
                # A run that has ended refuses it, which does no harm
                httpx.post(f"{run}/stop", auth=LOGIN)
                self._evaluation = {}

        def step(
            self, action: Action, timeout_s: Optional[float] = None, **kwargs: Any
        ) -> Observation:
            return asyncio.run(self.step_async(action, timeout_s=timeout_s, **kwargs))

        async def step_async(
            self, action: Action, timeout_s: Optional[float] = None, **kwargs: Any
        ) -> Observation:
            self._state.step_count += 1
            found = await super().step_async(action, timeout_s=timeout_s, **kwargs)
            found.reward = 0.0
            if not isinstance(action, CallToolAction) or not self._evaluation:
                return found
            said = getattr(found.result, "structured_content", None) or {}
            if said.get("status") == "answered":
                found.reward, found.done = await self._score(), True
            elif said.get("calls_left") == 0:
                found.done = True
            elif found.error is not None:
                # The server ends an evaluation whose agent has used all its calls, and
                # it may have an answer whose reply was lost
                status = (await self._read())["status"]
                found.done = status in ("answered", "expired", "void")
                found.reward = await self._score() if status == "answered" else 0.0
            return found

        async def _read(self) -> Dict[str, Any]:
            """The evaluation, as the server has it now."""
            url = f"{SERVER}/api/v1/evaluations/{self._evaluation['evaluation_id']}"
            async with httpx.AsyncClient(auth=LOGIN) as api:
                return (await api.get(url)).raise_for_status().json()

        async def _score(self) -> float:
            """The score of the evaluation, from 0 to 1."""
            async with asyncio.timeout(SCORED_WITHIN):
                while True:
                    found = await self._read()
                    if found["status"] == "void":
                        raise RuntimeError("the run was lost, so there is no score")
                    if found["score"] is not None:
                        return found["score"]
                    await asyncio.sleep(0.2)

        def _step_impl(
            self, action: Action, timeout_s: Optional[float] = None, **kwargs: Any
        ) -> Observation:
            raise ValueError("the only actions are to list the tools and to call one")

        @property
        def state(self) -> State:
            return self._state
    ```

    ```python title="examples/openenv/play.py"
    """An agent that looks for the hidden fault of a shop, and one episode of it, step by step.

    `python play.py 3` plays the episode with seed 3, with the environment that app.py serves.
    """

    import sys

    from openenv.core.env_server.mcp_types import CallToolAction
    from openenv.core.mcp_client import MCPToolClient

    ENVIRONMENT = "http://127.0.0.1:8000"
    PACKERS = "Shop.resources.packers.current_cap"
    PACKING = "Shop.service.packing.mean"


    def play(shop, seed, slow_above=60, show=False):
        """Plays one episode, and gives its reward.

        Args:
            shop: The client of the environment.
            seed: The seed, which decides the fault and when it begins.
            slow_above: The seconds for an order above which the agent calls packing slow.
            show: Whether to print each step.
        """

        def step(tool, **given):
            found = shop.step(CallToolAction(tool_name=tool, arguments=given))
            said = found.observation.result["structured_content"]
            if show:
                print(f"{tool} {given}")
                if tool == "advance" and "readings" in said:
                    now = said["readings"]
                    print(
                        f"    packers: {now['resources.packers.capacity']:.0f}, "
                        f"mean wait: {now['tasks.pack_order.wait_mean']:.0f} s"
                    )
                print(f"    reward: {found.reward}, end: {found.done}")
            return found, said

        shop.reset(seed=seed)
        orders, total = 0, 0.0  # the orders so far, and the seconds spent packing them
        while True:
            _, said = step("advance", time="15 min")
            if "readings" not in said:  # the simulation needs longer than a call waits
                continue
            readings, now = said["readings"], said["sim_ts"]
            count = readings["tasks.pack_order.finished"]
            seconds = readings["tasks.pack_order.service_mean"] * count
            packing = (seconds - total) / max(1, count - orders)
            orders, total = count, seconds
            if readings["resources.packers.capacity"] < 3:
                step("set_parameter", path=PACKERS, value=5)
                answer = {"fault": "fewer_packers", "began_at": now}
            elif packing > slow_above:
                step("set_parameter", path=PACKING, value=40)
                answer = {"fault": "slow_packing", "began_at": now}
            elif said["status"] == "ended":
                answer = {"fault": "none"}
            else:
                continue
            last, _ = step("submit_answer", **answer)
            return last.reward


    if __name__ == "__main__":
        with MCPToolClient(base_url=ENVIRONMENT).sync() as shop:
            play(shop, seed=int(sys.argv[1]), show=True)
    ```

    ```python title="examples/openenv/train.py"
    """Trains the agent of play.py: it learns from rewards when packing counts as slow."""

    from openenv.core.mcp_client import MCPToolClient

    from play import ENVIRONMENT, play

    TRAINING, NEW = range(1, 9), range(101, 109)


    def mean_reward(shop, seeds, slow_above):
        """The mean reward of the agent over one episode for each seed."""
        return sum(play(shop, seed, slow_above) for seed in seeds) / len(seeds)


    with MCPToolClient(base_url=ENVIRONMENT).sync() as shop:
        rewards = {}
        for slow_above in (30, 45, 60, 90, 120):
            rewards[slow_above] = mean_reward(shop, TRAINING, slow_above)
            print(f"slow above {slow_above} s: mean reward {rewards[slow_above]:.2f}")
        best = max(rewards, key=rewards.get)
        print(
            f"learned: {best} s, mean reward {mean_reward(shop, NEW, best):.2f} on new seeds"
        )
    ```

    ```yaml title="examples/openenv/openenv.yaml"
    spec_version: 1
    name: desflow_shop
    version: 0.1.0
    type: space
    runtime: fastapi
    app: app:app
    port: 8000
    validation:
      execution:
        kind: openenv_ws
        probe_path: validation/runtime.json
        dockerfile: Dockerfile
        context: .
      reward:
        range: [0.0, 1.0]
        oracle_tolerance: 0.0
        floor_margin: 0.1
      resources:
        cpu: 1.0
        memory_mb: 1024
        disk_mb: 512
        episode_timeout_s: 300.0
      capabilities:
        verifier:
          kind: reward_channel
      types:
        tags: [simulation, operations]
    ```

    ```toml title="examples/openenv/pyproject.toml"
    [project]
    name = "desflow-shop"
    version = "0.1.0"
    description = "The evaluations of a desflow server as an OpenEnv environment"
    requires-python = ">=3.12,<3.15"
    dependencies = ["httpx", "openenv==1.2.0"]

    [tool.uv]
    package = false
    ```

    ```dockerfile title="examples/openenv/Dockerfile"
    FROM python:3.14-slim
    COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv
    RUN useradd --uid 1000 --create-home shop
    WORKDIR /app
    COPY pyproject.toml uv.lock ./
    RUN uv sync --frozen --no-cache
    COPY . .
    ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1
    USER shop
    EXPOSE 8000
    CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
    ```
