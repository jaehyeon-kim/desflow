"""The tools of an AI agent that is evaluated. One MCP server serves every evaluation, and
the address of a request says which one it is about.

What an answer holds comes from the simulation at the time at which it stands, so the same
seed and the same calls give the same answers. No answer shows a label, the scenario, the
seed or the present value of a parameter.
"""

from typing import Annotated, Any, List, Mapping, Optional

from mcp.server.mcpserver import Context, MCPServer
from pydantic import Field

from desflow import __version__
from desflow.server import evaluations
from desflow.server.context import Server
from desflow.server.evaluations import Asked, Tool
from desflow.server.mcp.answers import (
    CHANGES,
    READS,
    answered,
    by_part,
    known,
    last_part,
)
from desflow.utils import checked_seconds

INSTRUCTIONS = """\
You look after a simulated system in which something may go wrong. Read your task with
get_task. The simulation stands still between your calls: advance lets it run on, and the
other tools show it at the time at which it stands. Change it with set_parameter. When you
know what is wrong, or that nothing is, call submit_answer once; that ends your access.
All times are seconds of simulation time."""


def make_server(server: Server) -> MCPServer:
    """The MCP server of the evaluations.

    Args:
        server: The server that the tools act on.
    """
    made = MCPServer(
        "desflow-evaluation", version=__version__, instructions=INSTRUCTIONS
    )
    tools = _Tools(server)
    for tool, hints in (
        (tools.get_task, READS),
        (tools.advance, CHANGES),
        (tools.list_parameters, READS),
        (tools.get_parameter, READS),
        (tools.set_parameter, CHANGES),
        (tools.get_state, READS),
        (tools.get_metrics, READS),
        (tools.get_records, READS),
        (tools.submit_answer, CHANGES),
    ):
        made.add_tool(answered(tool), annotations=hints)
    return made


class _Tools:
    def __init__(self, server: Server):
        self._server = server

    async def _call(
        self,
        context: Context,
        tool: str,
        arguments: Mapping[str, Any],
        work: Tool,
        waits: bool = True,
    ) -> dict[str, Any]:
        request = context.request_context.request
        assert request is not None  # every call comes over HTTP
        evaluation_id = request.path_params["evaluation_id"]
        given = {key: value for key, value in arguments.items() if value is not None}
        return await evaluations.call(
            self._server, evaluation_id, tool, given, work, waits
        )

    async def get_task(self, context: Context) -> dict[str, Any]:
        """Gives the task, the names of the possible faults, how long the simulation
        lasts, the goal, and how many calls are left."""

        async def work(asked: Asked) -> Any:
            return evaluations.task(asked)

        return await self._call(context, "get_task", {}, work, waits=False)

    async def advance(
        self,
        context: Context,
        time: Annotated[
            Any, Field(description="How long, in seconds or as in '10 min'")
        ],
    ) -> dict[str, Any]:
        """Lets the simulation run on for a time, at most to its end, and gives the
        readings after it. When the answer is that it is still advancing, call it again:
        that waits and does not add to the time."""
        seconds = checked_seconds(time, "time", ends=True)
        if seconds <= 0:
            raise ValueError("time is above 0")

        async def work(asked: Asked) -> Any:
            return await evaluations.advance(asked, seconds)

        return await self._call(context, "advance", {"time": time}, work)

    async def list_parameters(self, context: Context) -> dict[str, Any]:
        """Lists the parameters that you can change, with their limits. The value is the
        one of the start or your own last one; something else may have changed it."""

        async def work(asked: Asked) -> Any:
            return {"parameters": evaluations.parameters(asked)}

        return await self._call(context, "list_parameters", {}, work)

    async def get_parameter(self, context: Context, path: str) -> dict[str, Any]:
        """Gives one parameter, as list_parameters does."""

        async def work(asked: Asked) -> Any:
            return evaluations.parameter(asked, path)

        return await self._call(context, "get_parameter", {"path": path}, work)

    async def set_parameter(
        self,
        context: Context,
        path: str,
        value: Any,
        reason: Optional[str] = None,
    ) -> dict[str, Any]:
        """Changes a parameter at the time at which the simulation stands. The value must
        be within min and max, and at most max_step from the value you know."""

        async def work(asked: Asked) -> Any:
            return await evaluations.set_parameter(asked, path, value, reason)

        given = {"path": path, "value": value, "reason": reason}
        return await self._call(context, "set_parameter", given, work)

    async def get_state(
        self,
        context: Context,
        name: Annotated[
            Optional[str],
            Field(
                description="Only the resource, store, container, task or flow of "
                "this name"
            ),
        ] = None,
    ) -> dict[str, Any]:
        """Shows the latest readings of each part, such as the queue and the utilisation
        in percent of a resource. Means and counts are since the start."""

        async def work(asked: Asked) -> Any:
            seen = asked.seen
            return {"sim_ts": seen["sim_ts"], **by_part(seen["readings"], name)}

        return await self._call(context, "get_state", {"name": name}, work)

    async def get_metrics(
        self,
        context: Context,
        names: Annotated[
            Optional[List[str]],
            Field(
                description="Such as tasks.pack.wait_mean; without it the answer only "
                "lists the names"
            ),
        ] = None,
        window: Annotated[
            Optional[float], Field(gt=0, description="Only the last seconds")
        ] = None,
    ) -> dict[str, Any]:
        """Gives readings over time, as points of a time and a value. A long series is
        thinned."""

        async def work(asked: Asked) -> Any:
            series = asked.seen["series"]
            known(names or [], series)
            return {
                "sim_ts": asked.seen["sim_ts"],
                "metrics": {
                    name: last_part(series[name], window) for name in names or []
                },
                "names": sorted(series),
            }

        given = {"names": names, "window": window}
        return await self._call(context, "get_metrics", given, work)

    async def get_records(
        self,
        context: Context,
        limit: Annotated[int, Field(ge=1, le=200)] = 20,
    ) -> dict[str, Any]:
        """Gives the last events that the simulation published, oldest first."""

        async def work(asked: Asked) -> Any:
            return {"records": asked.seen["events"][-limit:]}

        return await self._call(context, "get_records", {"limit": limit}, work)

    async def submit_answer(
        self,
        context: Context,
        fault: Annotated[
            str, Field(description="One of the possible_faults of get_task")
        ],
        began_at: Annotated[
            Any,
            Field(
                description="The simulation time at which it began, in seconds from "
                "the start or as in '2 h'; not for none"
            ),
        ] = None,
    ) -> dict[str, Any]:
        """Says what is wrong and when it began. It can be called once, and ends your
        access. Make your changes before it, because the simulation then runs on to its
        end with them."""

        if began_at is not None:
            began_at = float(checked_seconds(began_at, "began_at", ends=True))

        async def work(asked: Asked) -> Any:
            return await evaluations.submit(asked, fault, began_at)

        given = {"fault": fault, "began_at": began_at}
        return await self._call(context, "submit_answer", given, work)
