"""The experiment file: what an experiment runs, compares and checks.

An experiment file is YAML read with the blueprint loader, so `!python` references and
`${VAR}` work as in a blueprint, and every model here forbids unknown keys, so a
misspelt key is reported with its line. `load_experiment` reads a file;
`ExperimentSpec` also takes the same settings as a Python mapping.
"""

import math
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from desflow.analysis.models import LowLevelModel
from desflow.analysis.precision import check_precision
from desflow.blueprint.loader import BlueprintError, SourceMap, read_document
from desflow.blueprint.models import unknown_key
from desflow.models.settings import plain
from desflow.utils import checked_seconds, suggestion


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)


class LowLevel(_Model):
    """A `model` written with the low-level API: its function and sim id."""

    function: Callable[..., Any]
    sim_id: str


class _At(ValueError):
    """A cross-field refusal that names the key it is about, as a location such as
    `("checks", 0, "variant")`, so the message gets that key's line."""

    def __init__(self, location: tuple, message: str):
        super().__init__(message)
        self.location = location


class Compare(_Model):
    """A `compare` entry: two variants compared run by run with the same seeds."""

    baseline: str
    variant: str


class Check(_Model):
    """A `checks` entry: a bound on one measure of one variant, or of every variant.

    `on: interval`, the default, checks the far end of the confidence interval (the
    upper end against `max`, the lower against `min`), so noise cannot pass a check;
    `on: mean` checks the mean only. A bound on a time takes seconds or a duration
    such as `10 min`.
    """

    measure: str
    variant: Optional[str] = None
    max: Optional[float] = None
    min: Optional[float] = None
    on: Literal["mean", "interval"] = "interval"

    @field_validator("max", "min", mode="before")
    @classmethod
    def _duration(cls, value: Any, info: Any) -> Any:
        if not isinstance(value, str):
            return value
        return checked_seconds(value, info.field_name, below_zero=True)

    @field_validator("max", "min")
    @classmethod
    def _finite_bound(cls, value: Any, info: Any) -> Any:
        if value is not None and not math.isfinite(value):
            raise ValueError(f"{info.field_name} must be a finite number, got {value}")
        return value

    @model_validator(mode="after")
    def _a_bound(self) -> "Check":
        if self.max is None and self.min is None:
            raise ValueError("a check needs max, min or both")
        if self.max is not None and self.min is not None and self.min > self.max:
            raise ValueError(
                f"min ({self.min:g}) is above max ({self.max:g}), so no value passes"
            )
        return self


class Observed(_Model):
    """The `observed` section: a CSV of values measured on the real system.

    Its columns are `measure`, `value`, `unit`, `population` and `horizon`. Each row
    is compared with the simulated measure of `variant`, the first variant when it
    is not given.
    """

    file: str
    variant: Optional[str] = None


class Range(_Model):
    """An `inputs_range` entry: the lowest and highest value an uncertain input may have."""

    low: float
    high: float

    @field_validator("low", "high")
    @classmethod
    def _finite_end(cls, value: float, info: ValidationInfo) -> float:
        if not math.isfinite(value):
            raise ValueError(f"{info.field_name} must be a finite number, got {value}")
        return value

    @model_validator(mode="after")
    def _in_order(self) -> "Range":
        if self.low >= self.high:
            raise ValueError(f"low ({self.low:g}) must be below high ({self.high:g})")
        return self


class Control(Range):
    """A `controls` entry of a search: the values a registry path may take.

    Without `step` it may take any value from `low` to `high`; a path that holds whole
    numbers, such as a capacity, needs one.
    """

    step: Optional[float] = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _whole_steps(self) -> "Control":
        if self.step is not None:
            steps = (self.high - self.low) / self.step
            if steps < 0.5 or not math.isclose(steps, round(steps), abs_tol=1e-6):
                last = self.low + math.floor(steps) * self.step
                raise ValueError(
                    f"high ({self.high:g}) is not a whole number of steps of "
                    f"{self.step:g} from low ({self.low:g}); the last one below it is "
                    f"{last:g}"
                )
        return self


class Search(_Model):
    """The `search` section: the controls to change, and what to look for.

    `minimize` and `maximize` take a measure, or measures and controls with their
    weights. `match` takes measures of the observed file with their weights, and looks for
    the settings that come closest to them. `keep` holds limits in the form of `checks`.
    """

    minimize: Union[str, Dict[str, float], None] = None
    maximize: Union[str, Dict[str, float], None] = None
    match: Optional[Dict[str, float]] = None
    keep: List[Check] = Field(default_factory=list)
    controls: Dict[str, Control] = Field(min_length=1)
    trials: int = Field(default=60, ge=2)

    @property
    def goal(self) -> Tuple[str, Dict[str, float]]:
        """Which of the three keys is set, and its weight for each name."""
        for kind in ("minimize", "maximize", "match"):
            value = getattr(self, kind)
            if value is not None:
                return kind, {value: 1.0} if isinstance(value, str) else value
        raise ValueError("search needs minimize, maximize or match")

    @model_validator(mode="after")
    def _one_goal(self) -> "Search":
        given = [
            k for k in ("minimize", "maximize", "match") if getattr(self, k) is not None
        ]
        if len(given) != 1:
            raise ValueError(
                "search needs one of minimize, maximize and match"
                + (f", not {' and '.join(given)}" if given else "")
            )
        kind, weights = self.goal
        if not weights:
            raise ValueError(f"{kind} is empty; name a measure")
        for name, weight in weights.items():
            if (
                not math.isfinite(weight)
                or weight == 0
                or (kind == "match" and weight < 0)
            ):
                raise ValueError(
                    f"{kind} {name}: the weight must be a finite number "
                    + ("above 0" if kind == "match" else "other than 0")
                    + f", got {weight:g}"
                )
        for index, check in enumerate(self.keep):
            if check.variant is not None:
                raise ValueError(
                    f"keep {index + 1} names the variant {check.variant}, but a limit "
                    f"applies to every setting; remove variant"
                )
        return self


class Precision(_Model):
    """The `precision` section: adds replications until the measures are precise.

    A measure is precise when the half-width of its interval is at most the share
    `relative` of its mean. The replications go on until each measure of each design is,
    for six replications in a row, or `max_replications` have run. `measures` names the
    ones the rule asks for, every measure when it is not given.
    """

    relative: float = Field(gt=0, lt=1)
    max_replications: int = 100
    measures: Optional[List[str]] = Field(default=None, min_length=1)


class ExperimentSpec(_Model):
    """A whole experiment file, or the same settings given in Python.

    `model` is the path of a YAML, builder or low-level file, a builder factory (a
    function with no arguments returning a new `SimulationContext`), a
    `LowLevelModel`, or in an experiment file a mapping
    of a low-level `function` and its `sim_id`. Relative paths are read from the
    experiment file's folder. `until` is where each replication's arrivals stop;
    `stop` and `drain` end each replication as `SimulationContext.run` does, and
    when they are not set a blueprint's own `run.stop` and `run.drain` apply.
    """

    experiment: str
    question: Optional[str] = None
    model: Any
    assumptions: List[str] = Field(default_factory=list)
    inputs: Dict[str, str] = Field(default_factory=dict)
    until: float = Field(gt=0)
    # Ends each replication early: a `Stop`, or for a low-level model a function of the environment; None keeps a
    # blueprint's run.stop
    stop: Any = None
    # At until, stop the arrivals and run on until the model is empty: true, or
    # a `Drain`; None keeps a blueprint's run.drain
    drain: Any = None
    warmup: Optional[float] = Field(default=None, ge=0)
    replications: int = Field(ge=2)
    # Adds replications to those above until the measures are precise
    precision: Optional[Precision] = None
    seed: int
    level: float = Field(default=0.95, gt=0, lt=1)
    pairing: Literal["common", "independent"] = "common"
    measures: List[str] = Field(min_length=1)
    variants: Dict[str, Dict[str, Any]] = Field(default_factory=lambda: {"base": {}})
    sweep: Dict[str, List[Any]] = Field(default_factory=dict)
    compare: List[Compare] = Field(default_factory=list)
    checks: List[Check] = Field(default_factory=list)
    observed: Optional[Observed] = None
    search: Optional[Search] = None
    # The range of each input that is not known exactly; each replication draws its own
    inputs_range: Dict[str, Range] = Field(default_factory=dict)
    limits: List[str] = Field(default_factory=list)
    output: Optional[str] = None
    workers: int = Field(default=1, ge=1)

    @field_validator("experiment")
    @classmethod
    def _folder_name(cls, value: str) -> str:
        # The name is the folder `results/<name>`, so it must be one folder name
        if value.strip() in ("", ".", "..") or "/" in value or "\\" in value:
            raise ValueError(
                f"experiment names the folder results/<experiment>, so it is a "
                f"single folder name, not '{value}'"
            )
        return value

    @field_validator("seed", mode="before")
    @classmethod
    def _seed_is_not_a_bool(cls, value: Any) -> Any:
        # YAML `yes` and `on` are true, which an int field would take as seed 1
        if isinstance(value, bool):
            raise ValueError(f"seed is a whole number of 0 or more, got {value}")
        return value

    @field_validator("seed")
    @classmethod
    def _seed_is_not_negative(cls, value: int) -> int:
        if value < 0:
            raise ValueError(f"seed is a whole number of 0 or more, got {value}")
        return value

    @field_validator("measures")
    @classmethod
    def _each_measure_once(cls, value: List[str]) -> List[str]:
        return list(dict.fromkeys(value))

    @field_validator("until", "warmup", mode="before")
    @classmethod
    def _duration(cls, value: Any, info: ValidationInfo) -> Any:
        # NaN, infinity and a bool are refused here; a value below 0 is left to
        # the field's own range check, so its text stays as it was
        if value is None:
            return None
        return checked_seconds(value, str(info.field_name), ends=True, below_zero=True)

    @field_validator("stop", "drain", mode="before")
    @classmethod
    def _as_mapping(cls, value: Any) -> Any:
        # A `Stop` or a `Drain` is read as the mapping a file gives
        return plain(value)

    @field_validator("model", mode="before")
    @classmethod
    def _model_form(cls, value: Any) -> Any:
        if isinstance(value, dict):
            low = LowLevel.model_validate(value)
            return LowLevelModel(low.function, low.sim_id)
        if isinstance(value, Path):
            return str(value)
        if isinstance(value, (str, LowLevelModel)) or callable(value):
            return value
        raise ValueError(
            "model is a file path, a !python builder factory, or a mapping of "
            "a low-level function and its sim_id"
        )

    @field_validator("sweep")
    @classmethod
    def _finite_lists(cls, value: Dict[str, List[Any]]) -> Dict[str, List[Any]]:
        for path, values in value.items():
            if not values:
                raise ValueError(f"sweep {path} needs at least one value")
            repeated = [v for i, v in enumerate(values) if v in values[:i]]
            if repeated:
                raise ValueError(
                    f"sweep {path} lists {repeated[0]!r} more than once; each value "
                    f"is one design"
                )
        return value

    @model_validator(mode="after")
    def _names_exist(self) -> "ExperimentSpec":
        if not self.variants:
            raise ValueError("variants needs at least one variant")
        names = set(self.variants)
        for path in self.sweep:
            for name, settings in self.variants.items():
                if path in settings:
                    raise ValueError(
                        f"variant {name} sets {path}, which the sweep also sets; "
                        f"set it in one place"
                    )
        if self.compare and self.pairing == "independent":
            raise ValueError(
                "compare needs pairing: common, because a comparison is made seed "
                "by seed"
            )
        for index, entry in enumerate(self.compare):
            if entry.baseline == entry.variant:
                raise _At(
                    ("compare", index, "variant"),
                    f"compare sets {entry.variant} against itself; the variant "
                    f"needs a baseline that differs",
                )
            for key in ("baseline", "variant"):
                name = getattr(entry, key)
                if name not in names:
                    raise _At(
                        ("compare", index, key),
                        f"compare names {name}, which is not a variant"
                        + _variant(name, names),
                    )
        for index, check in enumerate(self.checks):
            if check.variant is not None and check.variant not in names:
                raise _At(
                    ("checks", index, "variant"),
                    f"a check names {check.variant}, which is not a variant"
                    + _variant(check.variant, names),
                )
            if check.measure not in self.measures:
                raise _At(
                    ("checks", index, "measure"),
                    f"a check reads {check.measure}; add it to measures first",
                )
        if self.warmup is not None and self.warmup >= self.until:
            raise _At(
                ("warmup",),
                f"warmup ({self.warmup:g} s) must be before until ({self.until:g} s); "
                f"the measured window is until minus the warm-up",
            )
        self._search_fits()
        self._precision_fits()
        for path in self.inputs_range:
            taken = [n for n, settings in self.variants.items() if path in settings]
            if path in self.sweep or taken:
                raise _At(
                    ("inputs_range", path),
                    f"{path} is also set by "
                    + ("the sweep" if path in self.sweep else f"variant {taken[0]}")
                    + "; set it in one place",
                )
        if self.inputs_range and self.replications < 10:
            raise _At(
                ("replications",),
                f"inputs_range needs 10 replications or more, because each replication "
                f"is one draw of the inputs; got {self.replications}",
            )
        if self.observed and self.observed.variant not in (None, *names):
            raise _At(
                ("observed", "variant"),
                f"observed names {self.observed.variant}, which is not a variant"
                + _variant(self.observed.variant, names),
            )
        return self

    def _precision_fits(self) -> None:
        """Refuses a precision the replications cannot give, and a name it does not know."""
        precision = self.precision
        if precision is None:
            return
        for key, why in (
            ("search", "a search runs its best settings again with more replications"),
            ("inputs_range", "the draws of the inputs are laid out for a fixed number"),
        ):
            if getattr(self, key):
                raise _At(("precision",), f"precision cannot be used with {key}: {why}")
        try:
            check_precision(
                precision.relative, self.replications, precision.max_replications
            )
        except ValueError as exc:
            raise _At(("precision",), str(exc)) from None
        for name in precision.measures or []:
            if name not in self.measures:
                raise _At(
                    ("precision", "measures"),
                    f"precision reads {name}; add it to measures first",
                )

    def _search_fits(self) -> None:
        """Refuses a search beside what it replaces, and a name it does not know."""
        search = self.search
        if search is None:
            return
        for key, why in (
            ("variants", "a search tries settings of its own"),
            ("sweep", "a search tries settings of its own"),
            ("compare", "a search ranks its settings itself"),
            ("checks", "write the limits of a search under search.keep"),
            ("inputs_range", "each trial of a search runs with the model's own inputs"),
        ):
            if key in self.model_fields_set and getattr(self, key):
                raise _At((key,), f"{key} cannot be used with search: {why}")
        if self.pairing == "independent":
            raise _At(
                ("pairing",),
                "a search needs pairing: common, because its settings are ranked with "
                "the same seeds",
            )
        if self.observed is not None and self.observed.variant is not None:
            raise _At(
                ("observed", "variant"),
                "a search has no variants; the observed values are compared with the "
                "answer",
            )
        kind, weights = search.goal
        for name in weights:
            if name in self.measures or (kind != "match" and name in search.controls):
                continue
            raise _At(
                ("search", kind),
                f"{kind} reads {name}; add it to measures first"
                + ("" if kind == "match" else ", or name one of the controls"),
            )
        for index, check in enumerate(search.keep):
            if check.measure not in self.measures:
                raise _At(
                    ("search", "keep", index, "measure"),
                    f"keep reads {check.measure}; add it to measures first",
                )
        if kind == "match" and self.observed is None:
            raise _At(
                ("search", "match"),
                "match compares with observed values; name their file under observed",
            )


def _variant(name: Any, names: Any) -> str:
    """The end of a message for a name no variant has: the closest, or the variants."""
    return suggestion(name, names) or f"; the variants are {', '.join(sorted(names))}"


def load_experiment(path: Union[str, Path]) -> "tuple[ExperimentSpec, SourceMap]":
    """
    Reads and validates an experiment file.

    Args:
        path: The experiment file.

    Returns:
        The settings, and the map from each key to its line.

    Raises:
        BlueprintError: If the file is invalid; the message names the file and line.
    """
    data, source = read_document(path)
    try:
        spec = ExperimentSpec.model_validate(data)
    except ValidationError as exc:
        raise _error(exc, source) from None
    return spec, source


def _error(exc: ValidationError, source: SourceMap) -> BlueprintError:
    """Every validation error, each with the line of the key it names."""
    messages = []
    for error in exc.errors():
        location = tuple(error["loc"])
        cause = error.get("ctx", {}).get("error")
        if isinstance(cause, _At):
            location = cause.location
        where = ".".join(str(part) for part in location) or "top level"
        text = error["msg"].removeprefix("Value error, ")
        if error["type"] == "extra_forbidden":
            text = unknown_key(ExperimentSpec, location)
        messages.append(str(source.error(location, f"{where}: {text}")))
    return BlueprintError("\n".join(messages))
