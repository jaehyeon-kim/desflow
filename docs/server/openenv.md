# Train an AI Agent

Reinforcement learning trains an agent on many episodes, each with a reward. [OpenEnv](https://github.com/openenv/OpenEnv) is an open format for such environments. The folder [`examples/openenv`](https://github.com/jaehyeon-kim/desflow/tree/main/examples/openenv) turns the tests of [Test an AI Agent](test-an-agent.md) into one:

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

Clone the repository to get the folder. Start the server and upload `slow-orders`, as in [Run a Test](test-an-agent.md#run-a-test). Then start the environment:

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

`play.py` in the same folder plays one episode. It advances the simulation by 15 minutes and answers that there is no fault:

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

Seed 2 has no fault, so the answer is right.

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
