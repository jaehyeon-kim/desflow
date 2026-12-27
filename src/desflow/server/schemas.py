"""The objects the services and views return and the requests they take, which are also
the bodies of the REST API."""

from datetime import datetime
from typing import Annotated, Any, Dict, List, Literal, Optional, Tuple

from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator

Seconds = Annotated[float, Field(gt=0, allow_inf_nan=False)]
Factor = Annotated[float, Field(ge=0, allow_inf_nan=False)]
Seed = Annotated[int, Field(ge=0, lt=2**63)]


class Request(BaseModel):
    """A request's body, which refuses a field it does not know."""

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="before")
    @classmethod
    def _can_be_stored(cls, value: Any) -> Any:
        """Refuses what JSON can say and the database cannot hold."""
        _check_storable(value)
        return value


def _check_storable(value: Any) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            _check_storable(key)
            _check_storable(item)
    elif isinstance(value, list):
        for item in value:
            _check_storable(item)
    elif isinstance(value, str):
        if "\0" in value or any("\ud800" <= letter <= "\udfff" for letter in value):
            raise ValueError("a text holds a character that cannot be stored")
    elif isinstance(value, int) and not -(2**63) <= value < 2**63:
        raise ValueError("a whole number has more than 64 bits")


class RegistryPath(BaseModel):
    """A parameter of a version. A `null` value is no limit. `label`, `unit` and
    `description` name it in words, and `nodes` are the graph's nodes it belongs to."""

    path: str
    value: Any
    type: str
    nullable: bool
    label: str
    unit: str
    description: str
    nodes: List[str]


class RejectedFolder(BaseModel):
    """A folder in the storage that is not a simulation, and why."""

    folder: str
    error: str


class RecentRun(BaseModel):
    """One of the newest runs of a simulation."""

    run_id: str
    number: int
    status: str
    ended_at: Optional[datetime]


class SimulationSummary(BaseModel):
    """A simulation as the list shows it. `version_number` counts its versions from 1,
    `recent_runs` are the newest ten, newest first, and `next_run_at` is when its next
    schedule is due."""

    name: str
    kind: str
    current_version: str
    version_number: int
    recent_runs: List[RecentRun]
    next_run_at: Optional[datetime]
    parse_status: str
    parse_error: Optional[str]
    sim_id: Optional[str]
    updated_at: datetime
    deleted_at: Optional[datetime]


class SimulationList(BaseModel):
    """Every simulation, and the folders that are none."""

    sims: List[SimulationSummary]
    rejected: List[RejectedFolder]


class VersionSummary(BaseModel):
    """A version of a simulation. `number` counts them from 1 in the order the server
    first saw them, and the current one is the one whose files are in the storage."""

    version: str
    number: int
    is_current: bool
    detected_at: datetime
    parse_status: str


class Limits(BaseModel):
    """What the MCP tools may do with a parameter: its lowest and highest value, the most
    that one change moves it, the seconds between two changes, and its unit."""

    min: Optional[float]
    max: Optional[float]
    max_step: Optional[float]
    pace: float
    unit: Optional[str]


class Pattern(BaseModel):
    """What the `pattern` block of a version says about it, and the parameters that the
    MCP tools may change."""

    description: str
    tags: List[str]
    adjustable: Dict[str, Limits]


class SimulationDetail(SimulationSummary):
    """A simulation with one of its versions, the current one by default. `pattern` is
    null when the version has no such block."""

    version: str
    entry_file: str
    files: List[str]
    factor: Optional[float]
    until: Optional[float]
    registry_paths: List[RegistryPath]
    has_graph: bool
    pattern: Optional[Pattern] = None
    versions: List[VersionSummary]


class Uploaded(BaseModel):
    """The version an upload made. `known` is true when the server had these files
    before, so the upload made that earlier version the current one again."""

    name: str
    version: str
    version_number: int
    known: bool


class RunRequest(Request):
    """A run to start."""

    simulation: str
    version: Optional[str] = None
    params: Dict[str, Any] = {}
    until: Optional[Seconds] = None
    factor: Optional[Factor] = None
    seed: Optional[Seed] = None
    logical_start_time: Optional[str] = None
    go_live_at: Optional[str] = None
    actor: Optional[str] = None
    reason: Optional[str] = None
    request_key: Optional[str] = Field(default=None, min_length=1)


class RunStatus(BaseModel):
    """A run's id and its status."""

    run_id: str
    status: str


class RunStarted(RunStatus):
    """A run that was started, with its number among the runs of its simulation."""

    number: int


class Busiest(BaseModel):
    """The resource of a run with the highest mean utilisation, in percent, and how
    many wait for it now."""

    name: str
    utilization: float
    queue_length: float


class RunSummary(RunStarted):
    """A run as the list shows it. `error_line` is the last line of its error, and
    `busiest` is there only while the run is active."""

    simulation: str
    version: str
    version_number: int
    schedule_name: Optional[str]
    error_line: Optional[str]
    busiest: Optional[Busiest]
    not_responding_since: Optional[datetime]
    sim_ts: Optional[float]
    until: Optional[float]
    started_by: str
    actor: Optional[str]
    reason: Optional[str]
    schedule_id: Optional[int]
    scheduled_for: Optional[datetime]
    created_at: datetime
    started_at: Optional[datetime]
    ended_at: Optional[datetime]


class LiveState(BaseModel):
    """What an active run holds now."""

    values: Dict[str, Any]
    telemetry: Dict[str, Any]
    records: Dict[str, int]
    dropped: int


class RunDetail(RunSummary):
    """Everything about a run; `live` only while it is active."""

    params: Dict[str, Any]
    factor: Optional[float]
    seed: Optional[int]
    logical_start_time: Optional[str]
    go_live_at: Optional[str]
    exit_code: Optional[int]
    error: Optional[str]
    stop_requested_at: Optional[datetime]
    batches_left: Optional[int]
    changes_not_stored: int
    live: Optional[LiveState]


class ParamsRequest(Request):
    """A change of parameters of an active run."""

    params: Dict[str, Any] = Field(min_length=1)
    actor: Optional[str] = None
    reason: Optional[str] = None


class AppliedValue(BaseModel):
    """A value the run has stored, which can differ from the one asked for."""

    old: Any
    requested: Any
    new: Any
    sim_ts: float


class ParamsResult(BaseModel):
    """What became of each value of a change."""

    applied: Dict[str, AppliedValue]
    rejected: Dict[str, str]
    pending: List[str]


class ParamChange(BaseModel):
    """A change of a parameter that a run applied. With a `key`, one key of a mapping
    variable changed, and the two values are those of the key; `removed` is true when
    the change removed it."""

    change_id: int
    applied_at: datetime
    sim_ts: float
    path: str
    old_value: Any
    new_value: Any
    source: str
    actor: Optional[str]
    reason: Optional[str]
    key: Optional[str] = None
    removed: bool = False


class SeriesPoints(BaseModel):
    """A telemetry value over the run: its last reading in each interval. A built-in
    statistic has its name in words and the graph's node it belongs to; telemetry the
    model publishes itself has only its path."""

    interval: float
    points: List[Tuple[float, float]]
    label: Optional[str] = None
    unit: str = ""
    description: str = ""
    node: Optional[str] = None


class TelemetryHistory(BaseModel):
    """The shortened telemetry of a run."""

    omitted_paths: int = 0
    series: Dict[str, SeriesPoints] = {}


class Step(BaseModel):
    """A task that an entity went through. Each phase has its name, `wait` or `service`,
    with its start and end. The status of one that went on at the end is `unfinished`."""

    task: str
    start: float
    end: float
    status: str
    phases: List[Tuple[str, float, float]]


class EntityPath(BaseModel):
    """An entity's way through the model. `end` is null when it had not left yet."""

    key: str
    arrival: str
    start: float
    end: Optional[float]
    status: str
    steps: List[Step]


class Movements(BaseModel):
    """The way of every entity through a run that has ended, in simulation seconds. The
    record of a long run ends before the run does, and `complete` is then false.

    `resources` has a row for each change of a resource: the time, the busy units, the
    units or null for no limit, and how many wait. `stores` and `containers` have the
    time, the level and the room."""

    start: float = 0.0
    end: float = 0.0
    complete: bool = True
    entities: List[EntityPath] = []
    resources: Dict[str, List[Tuple[float, float, Optional[float], float]]] = {}
    stores: Dict[str, List[Tuple[float, float, Optional[float]]]] = {}
    containers: Dict[str, List[Tuple[float, float, Optional[float]]]] = {}


class Reading(BaseModel):
    """The latest value of a telemetry name. `path` is null when the value is made of
    several."""

    path: Optional[str]
    label: str
    unit: str = ""
    description: str = ""
    value: float


class Result(BaseModel):
    """What a run measured beside what the queueing formulas estimated. The estimate is
    null when there is none, or when the run did not keep the values of its version."""

    label: str
    unit: str
    description: str
    estimate: Optional[float]
    measured: float


class Member(BaseModel):
    """One of a family of resources, stores or containers, such as `desk[3]`, or a named
    unit of a resource, such as `packers.ana`."""

    name: str
    readings: List[Reading]


class RunNode(BaseModel):
    """A part of the model in a run. A family is one node, whose readings are those of
    its members together. The named units of a resource are its members too. Only a
    resource has a state."""

    id: str
    kind: str
    label: str
    opaque: bool
    parameters: List[RegistryPath]
    readings: List[Reading]
    members: List[Member]
    state: Optional[Literal["ok", "busy", "overloaded", "queue growing", "down"]]
    results: List[Result]


class GraphEdge(BaseModel):
    """A link between two nodes."""

    source: str
    target: str
    kind: str
    probability: Optional[float]


class RunNumber(BaseModel):
    """One of the numbers that say how a run is going, with the part it is about."""

    label: str
    value: float
    unit: str
    note: str
    node: Optional[str] = None


class RunGraph(BaseModel):
    """The graph of a run with the present values, or the last ones of a run that has
    ended. `parameters` and `readings` are those that belong to no node, and `sim_ts` is
    the simulation time of the values."""

    sim_ts: Optional[float]
    active: bool
    nodes: List[RunNode]
    edges: List[GraphEdge]
    parameters: List[RegistryPath]
    readings: List[Reading]
    numbers: List[RunNumber]


class EvaluationRequest(Request):
    """An evaluation of an AI agent to start. The same seed plants the same fault."""

    simulation: str
    version: Optional[str] = None
    seed: Optional[Seed] = None
    actor: Optional[str] = None
    reason: Optional[str] = None


class EvaluationStarted(BaseModel):
    """An evaluation that was started. `path` is the address of the agent's tools on this
    server, and `token` opens only them and is not shown again. The id is also that of
    its run."""

    evaluation_id: str
    seed: int
    path: str
    token: str
    warning: Optional[str]


class EvaluationAnswer(BaseModel):
    """What the agent said: the fault, when it began, and the simulation time of the
    answer."""

    fault: str
    began_at: Optional[float]
    sim_ts: float


class EvaluationSummary(BaseModel):
    """An evaluation. `status` is `waiting to start`, `open`, `answered`, `expired` or
    `void`. `score` is from 0 to 1, and null while there is none; `parts` are its parts,
    each 0 or 1. `fault_at` is in seconds from the start of the run."""

    evaluation_id: str
    simulation: str
    version: str
    seed: int
    status: str
    fault: str
    fault_at: Optional[float]
    answer: Optional[EvaluationAnswer]
    measured: Optional[float]
    score: Optional[float]
    parts: Optional[Dict[str, float]]
    calls: int
    created_at: datetime
    ended_at: Optional[datetime]


class EvaluationCall(BaseModel):
    """A call of the agent. `answer` is the answer as JSON, or why it was refused."""

    called_at: datetime
    tool: str
    arguments: Dict[str, Any]
    answer: str
    refused: bool


class EvaluationDetail(EvaluationSummary):
    """An evaluation with its task and every call of the agent, oldest first."""

    task: str
    history: List[EvaluationCall]


class LiveRecord(BaseModel):
    """A record of the run's stream."""

    seq: int
    type: str
    data: Dict[str, Any]


class ScheduleRequest(Request):
    """A schedule to add."""

    name: str = Field(min_length=1, max_length=100)
    simulation: str
    version: Optional[str] = None
    cron: str
    timezone: str = "UTC"
    params: Dict[str, Any] = {}
    until: Optional[Seconds] = None
    factor: Optional[Factor] = None
    seed: Optional[Seed] = None
    logical_start_time: Optional[str] = None
    go_live_at: Optional[str] = None
    overlap: Literal["skip", "allow", "replace"] = "skip"
    catchup: Literal["none", "latest", "all"] = "latest"
    max_catchup: int = Field(default=10, ge=1, le=1000)
    enabled: bool = True
    actor: Optional[str] = None


class ScheduleChange(Request):
    """The fields of a schedule to change. One that is left out stays as it is."""

    name: Optional[str] = None
    simulation: Optional[str] = None
    version: Optional[str] = None
    cron: Optional[str] = None
    timezone: Optional[str] = None
    params: Optional[Dict[str, Any]] = None
    until: Optional[Seconds] = None
    factor: Optional[Factor] = None
    seed: Optional[Seed] = None
    logical_start_time: Optional[str] = None
    go_live_at: Optional[str] = None
    overlap: Optional[Literal["skip", "allow", "replace"]] = None
    catchup: Optional[Literal["none", "latest", "all"]] = None
    max_catchup: Optional[int] = None
    enabled: Optional[bool] = None


class LastRun(RunStatus):
    """The newest run of a schedule."""

    started_at: Optional[datetime]


class ScheduleDetail(BaseModel):
    """A schedule."""

    schedule_id: int
    name: str
    simulation: str
    version: Optional[str]
    cron: str
    timezone: str
    params: Dict[str, Any]
    until: Optional[float]
    factor: Optional[float]
    seed: Optional[int]
    logical_start_time: Optional[str]
    go_live_at: Optional[str]
    overlap: str
    catchup: str
    max_catchup: int
    enabled: bool
    last_due_at: Optional[datetime]
    next_run_at: Optional[datetime]
    last_error: Optional[str]
    last_run: Optional[LastRun]
    created_by: Optional[str]
    created_at: datetime
    updated_at: datetime


class SchedulerHealth(BaseModel):
    """Whether the scheduler works, and when it last looked for due schedules."""

    status: Literal["ok", "not running"]
    last_pass_at: Optional[datetime]


State = Literal["ok", "error"]


class Health(BaseModel):
    """Whether the server works. `workers` is null when the server runs the
    simulations itself; otherwise it and `max_runs` count the workers that are alive."""

    db: State
    storage: State
    scheduler: SchedulerHealth
    active_runs: int
    queued_runs: int
    max_runs: int
    workers: Optional[int] = None

    @property
    def ok(self) -> bool:
        """Whether every part works."""
        return self.db == self.storage == self.scheduler.status == "ok"


class SecretChange(Request):
    """A secret to add or to change."""

    value: Optional[SecretStr] = Field(
        default=None,
        description="Its value, or nothing to keep the value it has.",
    )
    simulations: List[str] = Field(
        min_length=1,
        description="The simulations whose runs get it, which may be uploaded later.",
    )
    actor: Optional[str] = None


class Secret(BaseModel):
    """A secret without its value, which the server never gives back."""

    name: str
    simulations: List[str]
    created_at: Optional[datetime]
    updated_at: Optional[datetime]
    updated_by: Optional[str]


class SecretSaved(BaseModel):
    """What was saved."""

    name: str
    simulations: List[str]
    hidden: bool = Field(
        description="Whether logs show *** in place of the value. One that is shorter "
        "than 5 characters is not hidden."
    )


class SecretList(BaseModel):
    """The secrets by name."""

    secrets: List[Secret]
    can_change: bool = Field(description="Whether secrets can be added here.")
    reason: Optional[str] = Field(description="Why they cannot, or null.")
