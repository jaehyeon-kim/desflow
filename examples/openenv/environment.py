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
        async def submit_answer(fault: str, began_at: Optional[float] = None) -> dict:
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
