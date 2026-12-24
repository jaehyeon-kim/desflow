"""The objects the services and views return and the requests they take, which are also
the bodies of the REST API."""

from datetime import datetime
from typing import Annotated, Any, Dict, List, Literal, Optional, Tuple

from pydantic import BaseModel, ConfigDict, Field, model_validator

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
    """A parameter of a version. A `null` value is no limit."""

    path: str
    value: Any
    type: str
    nullable: bool


class RejectedFolder(BaseModel):
    """A folder in the storage that is not a simulation, and why."""

    folder: str
    error: str


class SimulationSummary(BaseModel):
    """A simulation as the list shows it."""

    name: str
    kind: str
    current_version: str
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
    """A version of a simulation."""

    version: str
    detected_at: datetime
    parse_status: str


class SimulationDetail(SimulationSummary):
    """A simulation with one of its versions, the current one by default."""

    version: str
    entry_file: str
    files: List[str]
    factor: Optional[float]
    until: Optional[float]
    registry_paths: List[RegistryPath]
    has_graph: bool
    versions: List[VersionSummary]


class Uploaded(BaseModel):
    """The version an upload made."""

    name: str
    version: str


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


class RunSummary(RunStatus):
    """A run as the list shows it."""

    simulation: str
    version: str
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
    """A change of a parameter that a run applied."""

    change_id: int
    applied_at: datetime
    sim_ts: float
    path: str
    old_value: Any
    new_value: Any
    source: str
    actor: Optional[str]
    reason: Optional[str]


class SeriesPoints(BaseModel):
    """A telemetry value over the run: its last reading in each interval."""

    interval: float
    points: List[Tuple[float, float]]


class TelemetryHistory(BaseModel):
    """The shortened telemetry of a run."""

    omitted_paths: int = 0
    series: Dict[str, SeriesPoints] = {}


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
    """Whether the server works."""

    db: State
    storage: State
    scheduler: SchedulerHealth
    active_runs: int

    @property
    def ok(self) -> bool:
        """Whether every part works."""
        return self.db == self.storage == self.scheduler.status == "ok"
