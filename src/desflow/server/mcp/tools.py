"""The tools of `/mcp`. Each calls the services and views that the REST API calls, and a
change also passes the limits of the simulation's `pattern` block.

No tool takes Python code. `create_pattern`, which a setting turns on, takes a blueprint,
and refuses one that names code, an address or a file.
"""

from datetime import datetime
from typing import Annotated, Any, Dict, List, Optional, Tuple

from mcp.server.mcpserver import MCPServer
from pydantic import BaseModel, Field

from desflow import __version__
from desflow.server import auth, schemas, services, views
from desflow.server.context import Server
from desflow.server.child.protocol import thinned
from desflow.server.db import utc_now
from desflow.server.errors import Conflict, Invalid, NotFound
from desflow.server.mcp.answers import (
    CHANGES,
    READS,
    STARTS,
    answered,
    by_part,
    known,
    last_part,
)
from desflow.server.mcp.limits import Pace, check_range, check_step, limits_of
from desflow.server.turns import Turns
from desflow.utils import checked_seconds, suggestion

INSTRUCTIONS = """\
These tools run discrete-event simulations on a desflow server. Find one with
search_patterns, read what it models and what can be changed with describe_pattern, and
start it with run_pattern. While it runs, get_state and get_metrics show how it goes, and
set_parameter changes it within the limits of the simulation. All times are seconds of
simulation time unless a tool says otherwise."""
CREATE_INSTRUCTIONS = """
save_variant keeps values that worked well as a simulation of its own, and create_pattern
adds a simulation from a blueprint."""
# The most points of one reading that an answer holds
POINTS = 60
RunId = Annotated[str, Field(description="The id that run_pattern or list_runs gave")]
Path = Annotated[str, Field(description="A path that list_parameters gives")]
Reason = Annotated[
    str, Field(min_length=1, description="Why, in a sentence, for the run's history")
]
_NEW_NAME = "A new name of lower-case letters, digits, hyphens and underscores"


class Found(BaseModel):
    """A simulation that matches a search."""

    name: str
    description: str
    tags: List[str]
    can_change: int


class Parameter(BaseModel):
    """A parameter. `limits` is null when the tools cannot change it."""

    path: str
    label: str
    description: str
    unit: str
    value: Any
    limits: Optional[schemas.Limits]


class Description(BaseModel):
    """What a simulation models. `until` is how long a run lasts, or null for no end, and
    `factor` is the real seconds of one simulated second, 0 being as fast as it can."""

    name: str
    description: str
    tags: List[str]
    estimate: str
    until: Optional[float]
    factor: Optional[float]
    adjustable: List[Parameter]
    other_parameters: int


class RunLine(BaseModel):
    """A run in a list."""

    run_id: str
    simulation: str
    number: int
    status: str
    sim_ts: Optional[float]
    until: Optional[float]
    started_by: str
    error: Optional[str]


class Changed(BaseModel):
    """What became of a change. `status` is `applied` with the values and the time, or
    `pending` when the run has not answered yet."""

    status: str
    path: str
    old: Any = None
    new: Any = None
    sim_ts: Optional[float] = None


class State(BaseModel):
    """How a run is going: each resource, store, container, task and flow by name, with
    its latest readings."""

    status: str
    sim_ts: Optional[float]
    until: Optional[float]
    error: Optional[str]
    resources: Dict[str, Dict[str, float]]
    stores: Dict[str, Dict[str, float]]
    containers: Dict[str, Dict[str, float]]
    tasks: Dict[str, Dict[str, float]]
    flows: Dict[str, Dict[str, float]]


class Metric(BaseModel):
    """A reading over time: the time and the value of each point."""

    label: Optional[str]
    unit: str
    points: List[List[float]]


class Metrics(BaseModel):
    """Readings of a run by name. `names` lists every one there is."""

    sim_ts: Optional[float]
    metrics: Dict[str, Metric]
    names: List[str]


def make_server(server: Server) -> MCPServer:
    """The MCP server with its tools.

    Args:
        server: The server that the tools act on.
    """
    create = server.settings.mcp_create
    made = MCPServer(
        "desflow",
        version=__version__,
        instructions=INSTRUCTIONS + (CREATE_INSTRUCTIONS if create else ""),
    )
    tools = _Tools(server)
    adding = ((tools.save_variant, STARTS), (tools.create_pattern, STARTS))
    for tool, hints in (
        (tools.search_patterns, READS),
        (tools.describe_pattern, READS),
        (tools.run_pattern, STARTS),
        (tools.stop_run, CHANGES),
        (tools.list_runs, READS),
        (tools.list_parameters, READS),
        (tools.get_parameter, READS),
        (tools.set_parameter, CHANGES),
        (tools.get_state, READS),
        (tools.get_metrics, READS),
        *(adding if create else ()),
    ):
        made.add_tool(answered(tool), annotations=hints)
    return made


class _Tools:
    def __init__(self, server: Server):
        self._server = server
        self._pace = Pace()
        self._turns = Turns()
        # The last value of each parameter that its run has not answered yet, and
        # when it was asked for
        self._unanswered: Dict[Tuple[str, str], Tuple[Any, datetime]] = {}

    @property
    def _actor(self) -> str:
        user = auth.actor(self._server.settings, None)
        return f"{user} (mcp)" if user else "mcp"

    async def search_patterns(
        self,
        query: Annotated[
            str, Field(description="Words that must all occur; empty lists everything")
        ] = "",
    ) -> List[Found]:
        """Finds simulations by the words of their name, description and tags."""
        words = query.casefold().split()
        found = []
        for row in await views.list_patterns(self._server):
            block = row["pattern"] or {"description": "", "tags": [], "adjustable": {}}
            text = " ".join([row["simulation"], block["description"], *block["tags"]])
            if all(word in text.casefold() for word in words):
                found.append(
                    Found(
                        name=row["simulation"],
                        description=block["description"],
                        tags=block["tags"],
                        can_change=len(block["adjustable"]),
                    )
                )
        return found

    async def describe_pattern(self, name: str) -> Description:
        """Describes a simulation: what it models, what the queueing formulas say about
        it, how long it runs, and the parameters that can be changed with their limits."""
        found = await self._simulation(name)
        block = found.pattern
        listed = {one.path: one for one in found.registry_paths}
        adjustable = block.adjustable if block else {}
        estimate = ""
        if found.has_graph:
            graph = await views.get_graph(self._server, name, found.version)
            estimate = graph["summary"]
        return Description(
            name=name,
            description=block.description if block else "",
            tags=block.tags if block else [],
            estimate=estimate,
            until=found.until,
            factor=found.factor,
            adjustable=[
                _parameter(listed[path], block) for path in adjustable if path in listed
            ],
            other_parameters=len(set(listed) - set(adjustable)),
        )

    async def run_pattern(
        self,
        name: str,
        overrides: Annotated[
            Optional[Dict[str, Any]],
            Field(description="Start values by path, within the limits"),
        ] = None,
        until: Annotated[
            Optional[Any],
            Field(description="The end, in seconds or as a duration such as '2 h'"),
        ] = None,
        seed: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> schemas.RunStarted:
        """Starts a run of a simulation and gives its id. Without overrides it runs with
        its own values. The run goes on by itself; follow it with get_state."""
        found = await self._simulation(name)
        for path, value in (overrides or {}).items():
            check_range(path, value, limits_of(found.pattern, path))
        request = schemas.RunRequest(
            simulation=name,
            # The version whose limits were checked, also when a new one has come since
            version=found.version,
            params=overrides or {},
            until=None if until is None else checked_seconds(until, "until", ends=True),
            seed=seed,
            actor=self._actor,
            reason=reason,
        )
        run, _ = await services.start_run(self._server, request, "mcp")
        return run

    async def save_variant(
        self,
        name: str,
        new_name: Annotated[str, Field(description=_NEW_NAME)],
        overrides: Annotated[
            Dict[str, Any],
            Field(
                min_length=1, description="The new values by path, within the limits"
            ),
        ],
    ) -> Description:
        """Saves a copy of a simulation with other values as a new simulation. The copy
        has the same limits, and the first one stays as it is. A value is changed only
        where the blueprint writes it as a plain number."""
        found = await self._simulation(name)
        for path, value in overrides.items():
            check_range(path, value, limits_of(found.pattern, path))
        await services.add_variant(
            self._server, found, new_name, overrides, self._actor
        )
        return await self.describe_pattern(new_name)

    async def create_pattern(
        self,
        name: Annotated[str, Field(description=_NEW_NAME)],
        blueprint: Annotated[str, Field(description="The YAML text of the blueprint")],
    ) -> Description:
        """Adds a simulation from a desflow blueprint. It is checked first, and a refusal
        names each mistake with its line, so correct them and call this again. Give it a
        pattern section, whose description says what it models and whose adjustable lists
        the parameters that can be changed. It has no sinks, inputs, files, Python code,
        tags such as !include, aliases or ${NAME}. The server keeps the records of its
        runs."""
        await services.add_draft(self._server, name, blueprint, self._actor)
        return await self.describe_pattern(name)

    async def stop_run(self, run_id: RunId) -> schemas.RunStatus:
        """Stops a run once its sinks have written their records, or cancels one that is
        still queued."""
        return await services.stop_run(self._server, run_id)

    async def list_runs(
        self,
        simulation: Optional[str] = None,
        status: Annotated[
            Optional[str],
            Field(
                description="One status or several with commas; active is each one "
                "that has not ended"
            ),
        ] = None,
        limit: Annotated[int, Field(ge=1, le=100)] = 20,
    ) -> List[RunLine]:
        """Lists runs, newest first, also those that a person or a schedule started."""
        rows = await views.list_runs(self._server, simulation, status, None, limit)
        return [
            RunLine(**{**row.model_dump(include=_LINE), "error": row.error_line})
            for row in rows
        ]

    async def list_parameters(
        self,
        run_id: RunId,
        fixed: Annotated[
            bool, Field(description="Also those that the tools cannot change")
        ] = False,
    ) -> List[Parameter]:
        """Lists the parameters of a run that can be changed, with the values they have
        now and their limits."""
        block = await self._pattern_of(run_id)
        found = [
            _parameter(one, block)
            for one in await views.get_parameters(self._server, run_id)
        ]
        return [one for one in found if fixed or one.limits is not None]

    async def get_parameter(self, run_id: RunId, path: Path) -> Parameter:
        """Gives one parameter of a run with the value it has now."""
        block = await self._pattern_of(run_id)
        return _parameter(await self._held(run_id, path), block)

    async def set_parameter(
        self, run_id: RunId, path: Path, value: Any, reason: Reason
    ) -> Changed:
        """Changes a parameter of a run while it runs. The value must be within min and
        max, at most max_step from the present one, and at least pace seconds of real
        time after the last change of the same parameter."""
        if not reason.strip():
            raise Invalid("a change needs a reason")
        run_id = views.run_key(run_id)
        block = await self._pattern_of(run_id)
        limits = limits_of(block, path)
        async with self._turns.turn(run_id):
            self._pace.check(run_id, path)
            check_range(path, value, limits)
            held = (await self._held(run_id, path)).value
            check_step(path, held, value, limits)
            # The run may still store the change before, so the step holds from it too
            waiting = await self._waiting(run_id, path)
            if waiting is not None:
                check_step(path, waiting[0], value, limits)
            request = schemas.ParamsRequest(
                params={path: value}, actor=self._actor, reason=reason
            )
            asked_at = utc_now()
            # A value of the wrong type and one the run refuses raise here
            result = await services.change_params(self._server, run_id, request)
            self._pace.changed(run_id, path, limits.pace)
        applied = result.applied.get(path)
        if applied is None:
            self._unanswered[run_id, path] = value, asked_at
            return Changed(status="pending", path=path)
        self._unanswered.pop((run_id, path), None)
        return Changed(
            status="applied",
            path=path,
            **applied.model_dump(include={"old", "new", "sim_ts"}),
        )

    async def _waiting(self, run_id: str, path: str) -> Optional[Tuple[Any, datetime]]:
        """The last value that the run has not answered, unless it has stored that
        change since."""
        waiting = self._unanswered.get((run_id, path))
        if waiting is None:
            return None
        value, asked_at = waiting
        for change in await views.get_changes(self._server, run_id):
            same = change.path == path and change.new_value == value
            if same and change.applied_at >= asked_at:
                del self._unanswered[run_id, path]
                return None
        return waiting

    async def get_state(
        self,
        run_id: RunId,
        name: Annotated[
            Optional[str],
            Field(
                description="Only the resource, store, container, task or flow of "
                "this name"
            ),
        ] = None,
    ) -> State:
        """Shows how a run is going: its status and clock, and the latest readings of
        each part, such as the queue and the utilisation in percent of a resource."""
        run = await views.get_run(self._server, run_id)
        latest = {
            path: series.points[-1][1]
            for path, series in (await self._readings(run)).items()
            if series.points
        }
        return State(
            status=run.status,
            sim_ts=run.sim_ts,
            until=run.until,
            error=run.error_line,
            **by_part(latest, name),
        )

    async def get_metrics(
        self,
        run_id: RunId,
        names: Annotated[
            Optional[List[str]],
            Field(
                description="Such as tasks.pack.wait_mean; without it the answer only "
                "lists the names"
            ),
        ] = None,
        window: Annotated[
            Optional[float],
            Field(gt=0, description="Only the last seconds of simulation time"),
        ] = None,
    ) -> Metrics:
        """Gives readings of a run over time, during the run and after it. A long series
        is thinned to 60 points."""
        run = await views.get_run(self._server, run_id)
        series = await self._readings(run)
        known(names or [], series)
        wanted = {
            name: Metric(
                label=series[name].label,
                unit=series[name].unit,
                points=thinned(last_part(series[name].points, window), POINTS),
            )
            for name in names or []
        }
        return Metrics(sim_ts=run.sim_ts, metrics=wanted, names=sorted(series))

    async def _simulation(self, name: str) -> schemas.SimulationDetail:
        try:
            found = await views.get_simulation(self._server, name)
        except NotFound:
            listed = [
                row["simulation"] for row in await views.list_patterns(self._server)
            ]
            raise NotFound(
                f"there is no simulation {name!r}{suggestion(name, listed)}"
            ) from None
        if found.deleted_at is not None:
            raise Conflict(f"simulation {name!r} is deleted")
        return found

    async def _pattern_of(self, run_id: str) -> Optional[schemas.Pattern]:
        """The block of the version that a run runs, not of a newer one."""
        row = await views.run_row(self._server, run_id)
        version = await views.version_row(
            self._server, row["simulation"], row["version"]
        )
        return schemas.Pattern(**version["pattern"]) if version["pattern"] else None

    async def _held(self, run_id: str, path: str) -> schemas.RegistryPath:
        listed = {
            one.path: one for one in await views.get_parameters(self._server, run_id)
        }
        if path not in listed:
            raise NotFound(
                f"{path!r} is not a parameter of this run{suggestion(path, listed)}"
            )
        return listed[path]

    async def _readings(
        self, run: schemas.RunDetail
    ) -> Dict[str, schemas.SeriesPoints]:
        """The readings of a run by their short name, such as `tasks.pack.finished`, or
        by the whole path for one that the model publishes itself."""
        history = await views.get_history(self._server, run.run_id)
        version = await views.version_row(self._server, run.simulation, run.version)
        prefix = f"{version['sim_id']}.stats."
        latest = run.live.telemetry if run.live is not None else {}
        found = {}
        for path, series in history.series.items():
            value = latest.get(path)
            if value is not None and run.sim_ts is not None and series.points:
                # The history can be a few seconds behind
                at = max(run.sim_ts, series.points[-1][0])
                if value != series.points[-1][1]:
                    series.points.append((at, float(value)))
            found[path.removeprefix(prefix)] = series
        return found


_LINE = {"run_id", "simulation", "number", "status", "sim_ts", "until", "started_by"}


def _parameter(
    one: schemas.RegistryPath, block: Optional[schemas.Pattern]
) -> Parameter:
    limits = block.adjustable.get(one.path) if block else None
    unit = limits.unit if limits and limits.unit else one.unit
    return Parameter(
        path=one.path,
        label=one.label,
        description=one.description,
        unit=unit,
        value=one.value,
        limits=limits,
    )
