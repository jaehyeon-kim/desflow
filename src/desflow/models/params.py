import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, Union

import numpy as np

from desflow.models.distributions import (
    LIST_PARAMETERS,
    PARAMETERS,
    TIME_LIST_PARAMETERS,
    TIME_PARAMETERS,
    Distribution,
    get_distribution,
)
from desflow.utils import time_to_seconds


def _number(value: Any) -> Union[int, float]:
    """A number as given, so an integer stays an integer; anything else as a float."""
    if isinstance(value, bool):
        raise ValueError(f"{value!r} is not a number")
    if isinstance(value, (int, float)):
        return value
    return float(value)


def _time(value: Any) -> Union[int, float]:
    """A number of seconds: a number as `_number` reads it, or a duration such as
    `"5 min"`."""
    try:
        return _number(value)
    except ValueError:
        return time_to_seconds(value) if isinstance(value, str) else _number(value)


def finite_number(name: str, value: Any) -> None:
    """Refuses a parameter that is a bool, NaN or infinite, naming it.

    The one check of a distribution parameter, run at load and on a live update.

    Args:
        name: The parameter's name.
        value: The value given.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number, got {value!r}")
    try:
        finite = math.isfinite(value)
    except OverflowError:
        raise ValueError(
            f"{name} must be a finite number, and this whole number is too large "
            f"for a float"
        ) from None
    if not finite:
        raise ValueError(f"{name} must be a finite number, got {value!r}")


@dataclass
class DistributionConfig:
    """
    Configuration for a statistical distribution used in the simulation.

    Its parameters can change during the run. For example, a Kafka message can set the
    `rate` of an 'exponential' distribution, and the next draw uses the new rate. The
    family (`dist`) is fixed at load, and
    only its parameters change live.

    Numbers are stored as given: an integer stays an integer, as in SimPy, and a live
    update to 0.5 is not cast to an integer. A parameter that is a time also takes a
    duration, such as `"5 min"`.
    The family and its parameters are checked when the config is built, against the
    registry of distributions in `desflow.models.distributions`.

    Attributes:
        dist (str): The family: exponential, normal, lognormal, truncated_normal,
            poisson, geometric, constant, uniform, triangular, gamma, weibull or
            empirical.
        rate (Optional[float]): Events per second, for exponential. Greater than 0.
            An exponential takes `mean`, the average gap in seconds, in its place:
            `rate` is set to 1 / `mean` and `mean` is left as None.
        mean (Optional[float]): The mean, for normal, lognormal, truncated_normal and
            poisson. Greater than 0 for lognormal; 0 or more for poisson.
        p (Optional[float]): The chance of success on each try, for geometric. Above 0
            and at most 1.
        std (Optional[float]): The standard deviation, 0 or more; 0 (or no value)
            gives the mean every time.
        low (Optional[float]): The lowest value: of a truncated normal (0 by
            default, and a draw below it is drawn again), a uniform or a triangular.
        value (Optional[float]): The time a constant distribution always gives.
            0 or more.
        high (Optional[float]): The highest value of a uniform or a triangular.
        mode (Optional[float]): The most likely value of a triangular.
        shape (Optional[float]): The shape of a gamma or a weibull. Greater than 0.
        scale (Optional[float]): The scale of a gamma or a weibull. Greater than 0.
        values (Optional[List[float]]): The values an empirical draws from.
        weights (Optional[List[float]]): One weight per empirical value.
        edges (Optional[List[float]]): The bin edges of an empirical histogram.
        counts (Optional[List[float]]): One count per empirical histogram bin.
        stream (Optional[str]): The name of the random sequence it draws from: its
            registry path without the sim id, such as `arrival.orders`. Set by the
            registry when the config is registered; not a constructor argument.
        factor (float): What each draw is multiplied by: 1, or the `factor` of an
            incident while it lasts. Not a constructor argument and not a registry
            path.

    Raises:
        ValueError: If the family is unknown, a parameter it does not take is given,
            or a parameter it takes is missing or out of range.
    """

    dist: str
    rate: Optional[float] = None
    mean: Optional[float] = None
    std: Optional[float] = None
    low: Optional[float] = None
    value: Optional[float] = None
    high: Optional[float] = None
    mode: Optional[float] = None
    shape: Optional[float] = None
    scale: Optional[float] = None
    values: Optional[List[float]] = None
    weights: Optional[List[float]] = None
    edges: Optional[List[float]] = None
    counts: Optional[List[float]] = None
    p: Optional[float] = None
    stream: Optional[str] = field(default=None, init=False, repr=False, compare=False)
    factor: float = field(default=1.0, init=False, repr=False, compare=False)

    if TYPE_CHECKING:
        # A time also takes a duration, such as "5 min", which is stored in seconds
        def __init__(
            self,
            dist: str,
            rate: Optional[float] = None,
            mean: Union[float, str, None] = None,
            std: Union[float, str, None] = None,
            low: Union[float, str, None] = None,
            value: Union[float, str, None] = None,
            high: Union[float, str, None] = None,
            mode: Union[float, str, None] = None,
            shape: Optional[float] = None,
            scale: Union[float, str, None] = None,
            values: Optional[Sequence[Union[float, str]]] = None,
            weights: Optional[Sequence[float]] = None,
            edges: Optional[Sequence[Union[float, str]]] = None,
            counts: Optional[Sequence[float]] = None,
            p: Optional[float] = None,
        ) -> None: ...

    def __post_init__(self):
        family = get_distribution(self.dist)
        for name in PARAMETERS:
            value = getattr(self, name)
            if value is None:
                continue
            read = (
                _time if name in (*TIME_PARAMETERS, *TIME_LIST_PARAMETERS) else _number
            )
            try:
                if name in LIST_PARAMETERS:
                    if isinstance(value, (str, bytes)) or not isinstance(
                        value, (Sequence, np.ndarray)
                    ):
                        # Read item by item, a text or a mapping would give numbers
                        # its writer never meant
                        raise TypeError(f"{value!r} is not a list")
                    setattr(self, name, [read(item) for item in value])
                else:
                    setattr(self, name, read(value))
            except (TypeError, ValueError):
                kind = "a list of numbers" if name in LIST_PARAMETERS else "a number"
                raise ValueError(
                    f"{self.dist} {name} must be {kind}, got {value!r}"
                ) from None
        if self.dist == "exponential" and self.mean is not None:
            self._rate_from_mean()
        for name, default in family.defaults.items():
            if getattr(self, name) is None:
                setattr(self, name, default)
        check_distribution(self)

    def _rate_from_mean(self) -> None:
        """Sets an exponential's `rate` from the `mean` given in its place and drops
        `mean`, so the registry path stays `rate` and an equal rate draws the same."""
        if self.rate is not None:
            raise ValueError(
                "exponential takes rate or mean, not both: rate is events per "
                "second, and mean is the average gap, 1 / rate"
            )
        mean = self.mean
        assert mean is not None  # only called with a mean
        if not mean > 0:
            raise ValueError(f"exponential mean must be greater than 0, got {mean}")
        if math.isinf(mean):
            raise ValueError(f"exponential mean must be a finite number, got {mean}")
        self.rate = 1.0 / mean
        self.mean = None


def check_distribution(config: DistributionConfig) -> None:
    """
    Checks a config against its family's rules in the registry of distributions.

    The registry calls this before it applies a live update, so the rules at load
    and on a live update are the same.

    Args:
        config: The config to check.

    Raises:
        ValueError: If the family is unknown, a parameter it does not take is set,
            or a parameter is missing or out of range.
    """
    family = get_distribution(config.dist)
    extra = [
        name
        for name in PARAMETERS
        if name not in family.parameters and getattr(config, name) is not None
    ]
    if extra:
        raise ValueError(
            f"{config.dist} does not take {', '.join(extra)}; it takes "
            f"{', '.join(family.parameters)}"
        )
    check_parameter_values(config)
    family.check(config)


def check_parameter_values(config: DistributionConfig) -> None:
    """
    Checks each set parameter of a config on its own: a number, not a bool, NaN or
    infinite.

    These checks do not read the other parameters, so a live update that is written
    before the others change can still be held to them.

    Args:
        config: The config to check.

    Raises:
        ValueError: If a parameter the family takes is not a finite number.
    """
    family = get_distribution(config.dist)
    for name in family.parameters:
        value = getattr(config, name)
        if value is None:
            continue
        for item in value if name in LIST_PARAMETERS else [value]:
            finite_number(f"{config.dist} {name}", item)


@dataclass
class CapacityConfig:
    """
    Configuration for the capacity of a simulated resource, container, or store.

    A value left as None is filled in when the holder registers. A resource's
    `current_cap` is 1, and `max_cap` is `current_cap`. A store's or container's
    `current_cap` is `max_cap` when that is given and no limit if not, and its
    `max_cap` is `current_cap`. `float("inf")` also means no limit.

    Attributes:
        current_cap (Optional[Union[int, float]]): The currently active capacity.
        max_cap (Optional[Union[int, float]]): The absolute physical maximum capacity.
    """

    current_cap: Optional[Union[int, float]] = None
    max_cap: Optional[Union[int, float]] = None


@dataclass
class Unit:
    """
    One named unit of a resource, such as a worker of a team.

    Both values are registry paths, `<sim_id>.resources.<name>.units.<unit>.speed` and
    `.on_duty`, so a scenario step or an ingress message can change them during a run.

    Attributes:
        speed (float): How fast it works: a service time is divided by it. Above 0;
            1 is the time as the task gives it.
        on_duty (bool): Whether it takes work. A unit that goes off duty while it works
            finishes that work first.
        skills (Optional[Sequence[str]]): What it can do: a request with a `skill` is
            served only by a unit that has it. None, the default, does everything. It
            is not a registry path.
    """

    speed: float = 1.0
    on_duty: bool = True
    skills: Optional[Sequence[str]] = None

    def __post_init__(self) -> None:
        if (
            isinstance(self.speed, bool)
            or not isinstance(self.speed, (int, float))
            or not 0 < self.speed < math.inf
        ):
            raise ValueError(f"speed must be a number above 0, got {self.speed!r}")
        if not isinstance(self.on_duty, bool):
            raise ValueError(f"on_duty must be true or false, got {self.on_duty!r}")
        if self.skills is not None:
            if (
                not isinstance(self.skills, (list, tuple))
                or not self.skills
                or not all(isinstance(each, str) and each for each in self.skills)
            ):
                raise ValueError(
                    f"skills is a list of one name or more, got {self.skills!r}; a "
                    f"unit without skills does everything"
                )
            self.skills = tuple(self.skills)
        # A path keeps the type it starts with, and a speed of 1 can become 1.2
        self.speed = float(self.speed)


@dataclass
class ResourceConfig(CapacityConfig):
    """
    Configuration for a resource: its capacity and its waiting-line limit.

    Attributes:
        current_cap (Optional[Union[int, float]]): The currently active capacity.
        max_cap (Optional[Union[int, float]]): The absolute physical maximum capacity.
        queue_limit (Optional[int]): The most requests that may wait, or None for no
            limit. It is the registry path `<sim_id>.resources.<name>.queue_limit`,
            and a change to the path applies from the next request.
        limit_path (bool): Whether the resource has that path. A resource built from
            a class with its own `PutQueue` sets its own limit and has none.
        units (Optional[Dict[str, Unit]]): Its named units, or None for a resource
            whose units are alike. The capacity is then the number of units, and
            only `on_duty` of a unit changes how many take work.
        choose (Optional[str]): Which free unit takes the next request, one of
            `resources.units.CHOICES`; None without `units`.
    """

    queue_limit: Optional[int] = None
    limit_path: bool = True
    units: Optional[Dict[str, Unit]] = None
    choose: Optional[str] = None


@dataclass
class ContainerConfig(CapacityConfig):
    """
    Configuration for a container: its capacity and the level it starts at.

    `current_cap` is the container's capacity, its largest level, as it is a
    resource's capacity. The level has a registry path of its own, `.level`, so a
    scenario or an ingress message can set it during a run, such as a restock.

    Attributes:
        current_cap (Union[int, float]): The capacity: the largest level.
        max_cap (Union[int, float]): The largest capacity a live update can set.
        level (Union[int, float]): The amount held when the run starts, kept as the
            type given, as `simpy.Container` keeps it. Defaults to 0.
    """

    level: Union[int, float] = 0


def _always_zero(config: DistributionConfig) -> bool:
    """Whether every draw of `config` is 0: no spread, and a mean of 0 or below, which
    the sampler raises to 0. A variance too large or too small to compute (an
    exponential `rate` of 1e-170 squares to 0, a uniform range of 1e200 squares past
    the largest float) is a spread, not a draw of 0."""
    family = get_distribution(config.dist)
    try:
        spread = family.variance(config)
    except ArithmeticError:
        return False
    return spread == 0 and family.mean(config) <= 0


def check_breakdown_advances(
    time_to_failure: DistributionConfig, repair: DistributionConfig, what: str
) -> None:
    """Refuses a breakdown whose failure and repair both always take 0 seconds.

    Such a resource fails and is repaired for ever at one instant, so the clock never
    moves and the run never reaches its end time.

    Args:
        time_to_failure: The time from a repair, or the start, to the next failure.
        repair: How long a repair takes.
        what: The place, such as `"resource 'm' breakdown"`.

    Raises:
        ValueError: With `what` in the message, if both always give 0.
    """
    if _always_zero(time_to_failure) and _always_zero(repair):
        raise ValueError(
            f"{what}: time_to_failure and repair both always give 0, so the "
            f"resource would fail and be repaired for ever at one instant; give "
            f"one of them a time above 0"
        )


@dataclass
class BreakdownConfig:
    """
    How a resource breaks down: the time to each failure, the repair time, and what
    happens to the work in progress.

    The next failure is drawn when a repair ends, or at the start. With the `calendar`
    clock it counts that time busy or idle, and with the `busy` clock only while the
    resource holds a unit. While down, the resource's capacity is 0; its `current_cap`
    keeps the planned value, which a change during the repair sets for its return.

    Attributes:
        time_to_failure (DistributionConfig): The time from a repair, or the start,
            to the next failure.
        repair (DistributionConfig): How long a repair takes.
        work (str): `interrupt` (the default) interrupts the tasks being served,
            which follow their `on_interrupt`; `finish` lets them finish, and no new
            task starts until the repair ends.
        clock (str): `calendar` (the default) or `busy`, the time the time to failure
            counts.
    """

    time_to_failure: DistributionConfig
    repair: DistributionConfig
    work: str = "interrupt"
    clock: str = "calendar"

    def __post_init__(self) -> None:
        if self.work not in ("interrupt", "finish"):
            raise ValueError(f"work must be interrupt or finish, got '{self.work}'")
        if self.clock not in ("calendar", "busy"):
            raise ValueError(f"clock must be calendar or busy, got '{self.clock}'")


def check_incident_advances(
    every: DistributionConfig, lasts: DistributionConfig, what: str
) -> None:
    """Refuses an incident whose two times both always take 0 seconds, because it would
    start and end for ever at one instant.

    Args:
        every: The time from the end of one, or the start of the run, to the next.
        lasts: How long one goes on.
        what: The place, such as `"incident 'slow_payments'"`.

    Raises:
        ValueError: With `what` in the message, if both always give 0.
    """
    if _always_zero(every) and _always_zero(lasts):
        raise ValueError(
            f"{what}: every and lasts both always give 0, so it would start and end "
            f"for ever at one instant; give one of them a time above 0"
        )


class NotGiven(Enum):
    """Stands for a value that was not given, where None is a value of its own."""

    VALUE = "not given"


@dataclass
class IncidentConfig:
    """
    A fault that comes at random, lasts for a drawn time, and ends.

    It either multiplies the times of whole distributions, with `factor`, or sets
    registry paths, with `value`.

    Attributes:
        targets (List[str]): What it changes: with `factor`, services and arrivals by
            their path, such as `Shop.service.pay`; with `value`, registry paths, such
            as `Shop.resources.packers.current_cap`.
        every (DistributionConfig): The time from the end of one, or the start of the
            run, to the start of the next.
        lasts (DistributionConfig): How long one goes on.
        factor (Optional[float]): What each time drawn from a target is multiplied by.
            Above 0. A service then takes longer with 5, and an arrival comes more
            often with 0.2.
        value (Any): What each target is set to. At the end it gets back the value it
            had, unless something else changed it meanwhile. None is the value "no
            limit" of a capacity.
        hits (Optional[int]): How many of the targets one incident takes, drawn at each
            start; None for all of them.
        record (Optional[Dict[str, Any]]): What its ground-truth records hold beside
            `incident` and `phase`.
        active (bool): Whether it can start when the run begins. The registry path
            `<sim_id>.incidents.<name>.active` turns it on and off.
    """

    targets: List[str]
    every: DistributionConfig
    lasts: DistributionConfig
    factor: Optional[float] = None
    value: Any = NotGiven.VALUE
    hits: Optional[int] = None
    record: Optional[Dict[str, Any]] = None
    active: bool = True

    def __post_init__(self) -> None:
        if (
            isinstance(self.targets, str)
            or not isinstance(self.targets, Sequence)
            or not self.targets
            or not all(isinstance(path, str) for path in self.targets)
        ):
            raise ValueError(
                f"an incident's targets are a list of registry paths, got "
                f"{self.targets!r}"
            )
        self.targets = list(self.targets)
        seen: Set[str] = set()
        for path in self.targets:
            if path in seen:
                raise ValueError(f"an incident's targets name '{path}' twice")
            seen.add(path)
        if (self.factor is None) == (self.value is NotGiven.VALUE):
            raise ValueError(
                "an incident needs a factor, which multiplies the times of its "
                "targets, or a value, which it sets them to"
                + ("" if self.factor is None else ", and not both")
            )
        if self.factor is not None:
            finite_number("an incident's factor", self.factor)
            if not self.factor > 0:
                raise ValueError(
                    f"an incident's factor must be above 0, got {self.factor!r}"
                )
        if self.hits is not None and (
            isinstance(self.hits, bool)
            or not isinstance(self.hits, int)
            or not 1 <= self.hits <= len(self.targets)
        ):
            raise ValueError(
                f"an incident's hits is a whole number from 1 to the number of its "
                f"targets, {len(self.targets)}, got {self.hits!r}"
            )
        if self.record is not None:
            if not isinstance(self.record, Mapping):
                raise ValueError(
                    f"an incident's record is a mapping of names to values, got "
                    f"{self.record!r}"
                )
            for key in ("incident", "phase"):
                if key in self.record:
                    raise ValueError(
                        f"an incident's record has a {key} already; give yours "
                        f"another name"
                    )
        if not isinstance(self.active, bool):
            raise ValueError(
                f"an incident's active is true or false, got {self.active!r}"
            )
        check_incident_advances(self.every, self.lasts, "an incident")


@dataclass
class SimParameter:
    """
    The parameters of one simulation, for a low-level model to register.

    This object is registered with the `SimulationRegistry`, which flattens
    the nested dictionaries into dot-notation paths (e.g., 'Shop.arrival.orders.rate').

    Attributes:
        sim_id (str): The unique prefix for this group of parameters (e.g., 'Shop').
        arrival (Dict[str, DistributionConfig]): Configurations for arrival generation rates.
        service (Dict[str, DistributionConfig]): Configurations for process task durations.
        resources (Dict[str, CapacityConfig]): Configurations for standard SimPy Resources.
        containers (Dict[str, CapacityConfig]): Configurations for continuous SimPy Containers.
            A `ContainerConfig` also sets the level the container starts at; a plain
            `CapacityConfig` starts it empty.
        stores (Dict[str, CapacityConfig]): Configurations for discrete SimPy Stores.
        breakdowns (Dict[str, BreakdownConfig]): How each named resource breaks
            down, registered at `<sim_id>.breakdown.<resource>.time_to_failure` and
            `.repair`.
        variables (Dict[str, Any]): Values of your own (numbers, text, lists or
            mappings) that can be changed during the run.
        faults (Dict[str, Dict[str, float]]): The rate of each delivery fault, by the
            sink's name, registered at `<sim_id>.faults.<sink>.<fault>.rate`.
        incidents (Dict[str, IncidentConfig]): The incidents, registered at
            `<sim_id>.incidents.<name>.every`, `.lasts` and `.active`.
    """

    sim_id: str
    arrival: Dict[str, DistributionConfig] = field(default_factory=dict)
    service: Dict[str, DistributionConfig] = field(default_factory=dict)
    # Standardized categories
    resources: Dict[str, CapacityConfig] = field(default_factory=dict)
    containers: Dict[str, CapacityConfig] = field(default_factory=dict)
    stores: Dict[str, CapacityConfig] = field(default_factory=dict)
    breakdowns: Dict[str, BreakdownConfig] = field(default_factory=dict)
    # Custom / User-Defined states
    variables: Dict[str, Any] = field(default_factory=dict)
    # The delivery faults of the sinks
    faults: Dict[str, Dict[str, float]] = field(default_factory=dict)
    incidents: Dict[str, IncidentConfig] = field(default_factory=dict)


def parameters_from_moments(
    family: Distribution, mean: float, std: float
) -> Dict[str, float]:
    """Returns the parameters of `family` that give this mean and standard deviation.

    The mean must be above 0, except for `constant`, whose value 0 gives a time
    of 0 on every draw. The result is checked against the family's rules, so a pair the family cannot have is
    refused.

    Args:
        family: The distribution family.
        mean: The mean, in seconds.
        std: The standard deviation, in seconds.

    Returns:
        Dict[str, float]: The family's parameters.

    Raises:
        ValueError: If no simple formula gives the family's parameters (the
            message is the family's `no_formula`), the std is negative, the mean
            is not above 0 for a family other than `constant`, or the family
            cannot have this pair.
    """
    if family.from_moments is None:
        raise ValueError(f"{family.name}: {family.no_formula}")
    if not std >= 0:
        raise ValueError(f"std must be 0 or more, got {std:g}")
    if family.name != "constant" and not mean > 0:
        raise ValueError(
            f"mean must be above 0 for {family.name}, got {mean:g}; for a time of 0 "
            "on every draw, use constant with value 0"
        )
    parameters = family.from_moments(mean, std)
    DistributionConfig(dist=family.name, **parameters)  # type: ignore[arg-type]
    return parameters
