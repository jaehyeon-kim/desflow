"""The two blocks of a blueprint that an AI agent uses on the server: `pattern` says what
the simulation is and what may be changed in it, and `evaluation` plants a fault for an
agent to find. A run started by `desflow run` ignores both.
"""

import math
from typing import Annotated, Any, Dict, List, Literal, Optional, Tuple, Union

from pydantic import Field, StrictFloat, StrictInt, field_validator, model_validator

from desflow.blueprint.loader import SourceMap
from desflow.builder.context import SimulationContext, parts_of, scratch_registry
from desflow.builder.scenario import walk_steps
from desflow.config import DEFAULT_STATS_LEVEL, STATS_LEVELS
from desflow.core.registry import ParamRejected, SimulationRegistry, value_kind
from desflow.core.rules import StrictModel
from desflow.core.statistics import STAT_LEVELS
from desflow.utils import checked_seconds, suggestion

Number = Union[StrictInt, StrictFloat]
Text = Annotated[str, Field(min_length=1)]
NO_FAULT = "none"
_CAPACITIES = ("current_cap", "max_cap", "queue_limit")
# The statistics of each part of a model, as `core/statistics.py` publishes them
_TIMES = ("wait_mean", "wait_max", "service_mean", "service_max")
_OUTCOMES = ("balked", "reneged", "failed", "interrupted", "preempted", "resumed")
_HOLDER = ("capacity", "level", "level_avg", "getters_waiting", "putters_waiting")
_MEASURES: Dict[str, Tuple[str, ...]] = {
    "resources": (
        *("capacity", "in_use", "queue_length", "queue_length_avg", "utilization"),
        *("utilization_avg", "down", "downtime", "failures"),
    ),
    "stores": _HOLDER,
    "containers": _HOLDER,
    "tasks": ("in_progress", "finished", *_OUTCOMES, *_TIMES),
    "flows": ("finished", "started", "in_system", "failed"),
}


def _time(value: Any, name: str) -> Any:
    return None if value is None else checked_seconds(value, name, ends=True)


class Adjustable(StrictModel):
    """What an agent may do with one parameter. `min` and `max` hold for a value that a
    run starts with and for a live change, `max_step` and `pace` for a live change.

    `max_step` is the most that one change moves a number. `pace` is the real time, in
    seconds or as a duration, before the same parameter can be changed again.
    """

    min: Optional[Number] = None
    max: Optional[Number] = None
    max_step: Optional[Number] = Field(default=None, gt=0)
    pace: float = Field(default=1.0, ge=0)
    unit: Optional[Text] = None

    @field_validator("pace", mode="before")
    @classmethod
    def _parse_pace(cls, value: Any) -> Any:
        return _time(value, "pace")

    @model_validator(mode="after")
    def _in_order(self) -> "Adjustable":
        for name in ("min", "max", "max_step"):
            number = getattr(self, name)
            if number is not None and not math.isfinite(number):
                raise ValueError(
                    f"{name} is a finite number; leave it out for no limit"
                )
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"min {self.min:g} is above max {self.max:g}")
        return self


class Pattern(StrictModel):
    """The `pattern` block: what a program or an AI agent reads to find a simulation on
    the server, and the parameters that it may change.

    `adjustable` maps a registry path to its limits. A path that is not listed cannot be
    changed through the server's MCP tools. The pages and the REST API still change
    every parameter.
    """

    description: Text
    tags: List[Text] = Field(default_factory=list)
    adjustable: Dict[str, Adjustable] = Field(default_factory=dict)


class FaultStep(StrictModel):
    """One change that a fault makes: the registry `path`, its new `value`, and a `key`
    for one entry of a mapping, as in a `scenario` step."""

    path: str
    value: Any
    key: Optional[str] = None


class FaultTime(StrictModel):
    """A time drawn evenly between `low` and `high`, with the seed of the evaluation."""

    gen: Literal["uniform"]
    low: float = Field(ge=0)
    high: float

    @field_validator("low", "high", mode="before")
    @classmethod
    def _parse(cls, value: Any, info: Any) -> Any:
        return _time(value, info.field_name)

    @model_validator(mode="after")
    def _in_order(self) -> "FaultTime":
        if self.low > self.high:
            raise ValueError(f"low {self.low:g} is above high {self.high:g}")
        return self


class Fault(StrictModel):
    """A fault: the `steps` that are all applied at the time `at`, counted from the start
    of the run. `at` is a time, or `{gen: uniform, low: ..., high: ...}`."""

    steps: List[FaultStep] = Field(min_length=1)
    at: Union[FaultTime, float]

    @field_validator("at", mode="before")
    @classmethod
    def _parse_at(cls, value: Any) -> Any:
        if isinstance(value, (dict, FaultTime)):
            return value
        return _time(value, "at")

    @property
    def latest(self) -> float:
        """The latest time at which it can begin."""
        return self.at.high if isinstance(self.at, FaultTime) else self.at


class Goal(StrictModel):
    """What the model must reach after the answer: a `measure`, such as
    `tasks.pack_order.wait_mean`, that is at most `max`, at least `min`, or both. The
    statistics start again when the agent has answered."""

    measure: str
    min: Optional[Number] = None
    max: Optional[Number] = None

    @model_validator(mode="after")
    def _has_a_limit(self) -> "Goal":
        if self.min is None and self.max is None:
            raise ValueError("a goal needs max, min or both")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"min {self.min:g} is above max {self.max:g}")
        return self


class Evaluation(StrictModel):
    """The `evaluation` block: a task for an AI agent, with faults that the server plants
    without saying so, and how the answer is scored.

    `faults` maps a name to a fault. The seed decides which one is planted and when, and
    `no_fault` is the share of the evaluations with none. The agent may make `max_calls`
    calls, and an evaluation without a call for `idle` of real time ends.
    """

    task: Text
    until: Optional[float] = Field(default=None, gt=0)
    faults: Dict[str, Fault] = Field(min_length=1)
    no_fault: float = Field(default=0.0, ge=0, lt=1)
    goal: Optional[Goal] = None
    max_calls: StrictInt = Field(default=200, ge=2)
    idle: float = Field(default=3600.0, gt=0)

    @field_validator("until", "idle", mode="before")
    @classmethod
    def _parse_time(cls, value: Any, info: Any) -> Any:
        return _time(value, info.field_name)

    @field_validator("faults")
    @classmethod
    def _no_reserved_name(cls, value: Dict[str, Fault]) -> Dict[str, Fault]:
        for name in value:
            if not name.strip() or name.lower() == NO_FAULT:
                raise ValueError(
                    f"a fault cannot be named {name!r}: {NO_FAULT} is the answer when "
                    f"nothing is wrong"
                )
        return value


def add_agent_blocks(
    pattern: Optional[Pattern],
    evaluation: Optional[Evaluation],
    until: Optional[float],
    context: SimulationContext,
    source: SourceMap,
) -> None:
    """Checks the two blocks against the model and keeps them on its context, where the
    server reads them.

    Args:
        pattern: The `pattern` block, or None.
        evaluation: The `evaluation` block, or None.
        until: The blueprint's `run.until`.
        context: The built context.
        source: The lines of the file's keys.

    Raises:
        BlueprintError: If a path, a limit, a time or a measure does not fit the model.
    """
    defaults = parts_of(context).defaults
    if pattern is not None:
        _check_adjustable(pattern, context, source)
        defaults.pattern = pattern.model_dump()
    if evaluation is not None:
        end = evaluation.until if evaluation.until is not None else until
        if end is None:
            raise source.error(
                ("evaluation",),
                "evaluation needs until, because the file has no run.until",
            )
        if not math.isfinite(end):
            raise source.error(
                ("evaluation",),
                "evaluation needs until, because the run.until of the file never ends",
            )
        _check_faults(evaluation, end, context, source)
        if evaluation.goal is not None:
            _check_measure(evaluation.goal.measure, context, source)
            if pattern is None or not pattern.adjustable:
                raise source.error(
                    ("evaluation", "goal"),
                    "a goal needs pattern.adjustable, because an agent changes only "
                    "the parameters that it lists",
                )
        defaults.evaluation = {**evaluation.model_dump(), "until": end}


def _check_adjustable(
    pattern: Pattern, context: SimulationContext, source: SourceMap
) -> None:
    """Refuses a path that is no parameter, and limits that its value does not fit."""
    registry = scratch_registry(context)
    # Another one, whose values the limits change and set back
    tried = scratch_registry(context)
    for path, limits in pattern.adjustable.items():
        where = ("pattern", "adjustable", path)
        try:
            held = registry.get(path).value
        except KeyError:
            raise source.error(
                where,
                _no_path(path, registry),
            ) from None
        numeric = value_kind(registry, path).type in ("int", "number")
        given = [
            n for n in ("min", "max", "max_step") if getattr(limits, n) is not None
        ]
        if given and not numeric:
            raise source.error(
                (*where, given[0]),
                f"'{path}' holds {held!r}, which is no number, so it takes no {given[0]}",
            )
        if held is None or not numeric:
            continue
        low = -math.inf if limits.min is None else limits.min
        high = math.inf if limits.max is None else limits.max
        if not low <= held <= high:
            raise source.error(
                where,
                f"'{path}' starts at {held:g}, outside its limits of "
                f"{_shown(limits.min, 'no lowest')} to {_shown(limits.max, 'no highest')}",
            )
        for name in ("min", "max"):
            limit = getattr(limits, name)
            if limit is None or path.endswith(_CAPACITIES):
                continue  # a capacity depends on the highest one, which can change
            try:
                tried.change(path, limit)
                tried.change(path, held)
            except ParamRejected as exc:
                raise source.error((*where, name), exc.reason) from None


def _no_path(path: str, registry: SimulationRegistry) -> str:
    paths = list(registry.paths())
    near = suggestion(path, paths) or f"; the model has {', '.join(paths)}"
    return f"'{path}' is not a registry path{near}"


def _shown(limit: Optional[float], none: str) -> str:
    return none if limit is None else f"{limit:g}"


def _check_faults(
    evaluation: Evaluation, end: float, context: SimulationContext, source: SourceMap
) -> None:
    """Refuses a fault that can begin after the end, and a step that the run would
    refuse."""
    hidden = f"{context.sim_id}.faults."
    for name, fault in evaluation.faults.items():
        where = ("evaluation", "faults", name)
        latest = context.initial_time + fault.latest
        if latest >= end:
            raise source.error(
                (*where, "at"),
                f"the fault can begin at {latest:g} s, which is not before the "
                f"end of the evaluation at {end:g} s",
            )
        for index, step in enumerate(fault.steps):
            if step.path.startswith(hidden):
                raise source.error(
                    (*where, "steps", index, "path"),
                    "a delivery fault cannot be planted, because an agent sees the "
                    "records before they are delivered, so it could only guess",
                )
        registry = scratch_registry(context)
        steps = [(0.0, step.path, step.value, step.key) for step in fault.steps]
        for index, problem, detail in walk_steps(steps, registry, lambda path: False):
            if problem == "path":
                path = fault.steps[index].path
                detail = _no_path(path, registry)
            if problem is not None:
                raise source.error((*where, "steps", index, problem), detail)


def _check_measure(measure: str, context: SimulationContext, source: SourceMap) -> None:
    """Refuses a measure that the server's runs of this model do not have."""
    where = ("evaluation", "goal", "measure")
    kind, _, rest = measure.partition(".")
    owner, _, statistic = rest.rpartition(".")
    if kind not in _MEASURES or not owner:
        raise source.error(
            where,
            f"'{measure}' is no measure. One is written as in tasks.<name>.wait_mean, "
            f"and starts with {', '.join(_MEASURES)}",
        )
    if statistic not in _MEASURES[kind]:
        level = STAT_LEVELS.get(statistic)
        if level is not None and level > STATS_LEVELS.index(DEFAULT_STATS_LEVEL):
            raise source.error(
                where,
                f"the server does not collect {statistic}, so it cannot be a goal",
            )
        raise source.error(
            where, f"{kind} have no '{statistic}'; one of {', '.join(_MEASURES[kind])}"
        )
    parts = parts_of(context)
    holders, arrivals = parts.holders, parts.arrivals
    known = {
        "resources": set(holders.resources_config),
        "stores": set(holders.stores_config),
        "containers": set(holders.containers_config),
        "tasks": set(parts.tasks.specs),
        # The entities of an arrival are a flow of its name
        "flows": {
            *arrivals.spawns,
            *arrivals.configs,
            *arrivals.replays,
            *arrivals.streams,
        },
    }[kind]
    # A member of a family, such as desks[2]: only resources, stores and containers
    # have families
    family = parts.families.by_name.get(owner.partition("[")[0])
    is_member = owner.endswith("]") and family is not None and f"{family.kind}s" == kind
    if owner not in known and not is_member:
        raise source.error(
            where,
            f"the model has no '{owner}' in its {kind}" + suggestion(owner, known),
        )
