"""One way to run a model written in any of the three APIs, for replications and
experiments.

A model is a YAML blueprint path, a builder factory (a function with no arguments
that returns a new `SimulationContext`), or a `LowLevelModel`: a function that builds
the model in a given environment with a given sampler, and the model's `sim_id`.
`run_once` runs any of them unpaced, with no ingress and no egress, and returns the
statistics it measured.
`spawn_seeds` gives each run its seed, and `values_of` reads one measure from the
results of the runs.
"""

import contextlib
import copy
import dataclasses
import logging
import pickle
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import numpy as np
from simpy import Environment

from desflow.models.settings import plain
from desflow.builder.context import SimulationContext, parts_of
from desflow.core.environment import (
    DynamicRealtimeEnvironment,
    end_is_set,
    schedule_urgent,
)
from desflow.core.sampler import Sampler
from desflow.core.statistics import published_value
from desflow.utils import checked_seconds, is_builder_file


# The registry warns of each value that it changes, in every run of a study
_REGISTRY_LOG = logging.getLogger("desflow.core.registry")
_MOST_TEXTS = 1000


class _FirstTime(logging.Filter):
    """Lets a text through when it is logged for the first time."""

    def __init__(self) -> None:
        super().__init__()
        self._seen: Set[str] = set()

    def filter(self, record: logging.LogRecord) -> bool:
        text = record.getMessage()
        if text in self._seen:
            return False
        if len(self._seen) < _MOST_TEXTS:
            self._seen.add(text)
        return True


@contextlib.contextmanager
def warns_once() -> Iterator[None]:
    """Shows each warning of the registry once for all the runs inside it."""
    if any(isinstance(each, _FirstTime) for each in _REGISTRY_LOG.filters):
        yield
        return
    first_time = _FirstTime()
    _REGISTRY_LOG.addFilter(first_time)
    try:
        yield
    finally:
        _REGISTRY_LOG.removeFilter(first_time)


@dataclass(frozen=True)
class LowLevelModel:
    """
    A model written with the low-level API, for `replicate` and `run_experiment`.

    Attributes:
        function (Callable): Called as `function(env, sampler)` once per run. It
            registers the parameters, builds the resources and starts the processes,
            and draws every random number from `sampler`. It does not set up the
            statistics or the sinks: the runner does. To be drained, it returns the
            processes that start its arrivals, which a drain interrupts at `until`,
            and reports its entities with `env.stats.flow_started` and
            `flow_finished`, so the drain knows when the model is empty.
        sim_id (str): The sim id the parameters are registered under, which the
            statistics' names start with.
    """

    function: Callable[[DynamicRealtimeEnvironment, Sampler], Any]
    sim_id: str


Model = Union[str, Path, Callable[[], SimulationContext], LowLevelModel]


@dataclass
class RunResult:
    """
    What one unpaced run of a model measured.

    Attributes:
        readings (Dict[str, Any]): Every statistic, by its published name.
        streams (List[str]): The names of the random streams the run drew from.
        sim_id (str): The model's sim id.
        parameters (Dict[str, Any]): Every distribution and capacity by registry
            path, as the run started, after its overrides.
        ended_at (float): The clock's reading at the end of the run, after a drain.
        windows (List[Dict[str, Any]]): The statistics of each window of the run on its
            own, for a run that was cut into windows; `readings` is then the last one.
        started_at (float): The clock's reading at the start of the run.
    """

    readings: Dict[str, Any]
    streams: List[str]
    sim_id: str
    parameters: Dict[str, Any] = field(default_factory=dict)
    ended_at: float = 0.0
    windows: List[Dict[str, Any]] = field(default_factory=list)
    started_at: float = 0.0


def spawn_seeds(seed: int, n: int) -> List[int]:
    """
    Returns `n` plain integer seeds spawned from `seed`.

    Each is a child of `numpy.random.SeedSequence(seed)`, turned into one integer
    that `desflow run --seed` or `random_seed` takes, so any replication repeats on
    its own.

    Args:
        seed: The seed of the whole set.
        n: How many seeds.

    Returns:
        List[int]: The seeds, the same list for the same `seed` every time.
    """
    return [
        int(child.generate_state(1)[0])
        for child in np.random.SeedSequence(seed).spawn(n)
    ]


def values_of(
    results: Sequence[RunResult], measure: str, seen: Optional[Set[str]] = None
) -> List[float]:
    """Returns one measure's value in each run.

    A count the statistics leave out while it is 0, such as `reneged` or a flow's
    `started`, is 0 in a run that did not publish it, when a run published another
    statistic of its task or flow (`published_value`).

    Args:
        results: The runs.
        measure: The statistic's name without the sim id.
        seen: The names every run of the study published, such as the runs of the
            other designs of an experiment; None for the names of `results`.

    Returns:
        List[float]: The values, in run order.

    Raises:
        ValueError: If another statistic is missing from a run, such as a mean wait
            in a run where no task started.
    """
    values = []
    if seen is None:
        seen = {name for result in results for name in result.readings}
    for i, result in enumerate(results, start=1):
        value = published_value(
            result.readings,
            f"{result.sim_id}.stats.{measure}",
            seen,
            prefix=f"{result.sim_id}.stats.",
        )
        if value is None:
            raise ValueError(
                f"{measure} has no value in run {i}: nothing it measures happened "
                f"in that run. Run longer, or choose another measure"
            )
        values.append(value)
    return values


def seconds(
    value: Union[float, str, None], what: str = "until", *, ends: bool = True
) -> Optional[float]:
    """Reads seconds, or a duration such as `"8 h"`; None stays None.

    Args:
        value: A number of seconds, a duration, or None.
        what: The setting, such as `"warmup"`, for the refusal.
        ends: Whether infinity is refused, as it is for the end of a run that is
            not paced.

    Returns:
        Optional[float]: The seconds, or None.

    Raises:
        ValueError: If `value` is a bool, NaN, below 0 or, with `ends`, infinite,
            naming `what`.
    """
    if value is None:
        return None
    return float(checked_seconds(value, what, ends=ends))


def describe(model: Model) -> str:
    """Returns a short name for the model, for messages and experiment evidence.

    Args:
        model: A blueprint path, a builder factory or a `LowLevelModel`.

    Returns:
        str: The path, or the function's module and name.
    """
    if isinstance(model, (str, Path)):
        return str(model)
    target: Any = model.function if isinstance(model, LowLevelModel) else model
    module = getattr(target, "__module__", "")
    name = getattr(target, "__qualname__", repr(target))
    return f"{module}:{name}" if module else name


def check_importable(model: Model) -> None:
    """Checks that another process can run the model, as `workers` above 1 needs.

    Args:
        model: A blueprint path, a builder factory or a `LowLevelModel`.

    Raises:
        ValueError: If the model cannot be sent to another process, such as a
            lambda, a function defined inside another function, or one defined in
            an interactive session or `python -c`.
    """
    target = model.function if isinstance(model, LowLevelModel) else model
    main = sys.modules.get("__main__")
    if (
        getattr(target, "__module__", None) == "__main__"
        and getattr(main, "__file__", None) is None
    ):
        # A function typed into python -c, a REPL or a notebook pickles by name,
        # but a worker process has no such module to find it in
        raise ValueError(
            f"workers above 1 run each replication in another process, which must "
            f"import the model; {describe(model)} was defined in an interactive "
            f"session or python -c, so it cannot be imported there. Put the "
            f"function in a file and import it from there, or use workers=1"
        )
    try:
        pickle.loads(pickle.dumps(model))
    except Exception as exc:
        raise ValueError(
            f"workers above 1 run each replication in another process, which must "
            f"import the model; {describe(model)} cannot be imported there ({exc}). "
            f"Pass a blueprint path or a function defined at the top of a module, "
            f"or use workers=1"
        ) from None


def python_file_refusal(model: Union[str, Path]) -> Optional[str]:
    """Returns why a blueprint path that names a Python file is refused, or None.

    Args:
        model: A blueprint path.

    Returns:
        Optional[str]: The message for a `.py` path, else None.
    """
    if not is_builder_file(model):
        return None
    return (
        f"model {model} is a Python file, and a model path is a YAML blueprint; "
        f"pass a builder model as a function that returns a new SimulationContext "
        f"(in an experiment file, `!python module.function`)"
    )


def context_of(model: Model) -> Optional[SimulationContext]:
    """Returns a new context for a blueprint path or a builder factory.

    Args:
        model: A blueprint path, a builder factory or a `LowLevelModel`.

    Returns:
        Optional[SimulationContext]: A context built for this run alone, or None for
            a low-level model.

    Raises:
        TypeError: If a factory returns something other than a `SimulationContext`.
        ValueError: If a path names a Python file.
    """
    if isinstance(model, LowLevelModel):
        return None
    if isinstance(model, (str, Path)):
        refusal = python_file_refusal(model)
        if refusal:
            raise ValueError(refusal)
        return SimulationContext.from_yaml(model)
    context = model()
    if not isinstance(context, SimulationContext):
        raise TypeError(
            f"{describe(model)} returned {type(context).__name__}; a builder model "
            f"is a function returning a new SimulationContext. Wrap a low-level "
            f"function in LowLevelModel(function, sim_id)"
        )
    return context


def default_until(model: Model) -> Optional[float]:
    """Returns the model's `run.until`: a blueprint's, or the one a factory's context
    holds because the factory loads a blueprint.

    Args:
        model: A blueprint path, a builder factory or a `LowLevelModel`.

    Returns:
        Optional[float]: The until in seconds, or None for a low-level model or a
            model without one.

    Raises:
        TypeError: If a factory returns something other than a `SimulationContext`.
    """
    if isinstance(model, (str, Path)):
        from desflow.blueprint.build import build

        return build(model)[1].until
    context = context_of(model)
    return None if context is None else parts_of(context).defaults.until


def _build(
    model: Model,
    seed: int,
    warmup: Optional[float],
    stats: str,
    overrides: Optional[Mapping[str, Any]],
    until: Optional[float] = None,
    stop: Any = None,
    drain: Any = None,
) -> Tuple[
    DynamicRealtimeEnvironment,
    Sampler,
    str,
    Callable[[], None],
    Optional[SimulationContext],
    Any,
]:
    """Builds one run of a model up to the moment its clock starts.

    Also returns what restores the model's parameters after the run, and the
    context of a blueprint or builder model, which `start()` has started: its
    `finish()` runs it to the end `run()` would, `run.stop` and `run.drain`
    included.
    """
    context = context_of(model)
    if context is not None:
        context.factor = 0.0
        context.go_live_at = None
        context.strict = None
        if warmup is not None:
            context.warmup = warmup
        if context.warmup:
            _check_warmup(context.initial_time + context.warmup, until)
        context.start(
            until,
            stop,
            drain,
            seed=seed,
            overrides=overrides,
            stats=stats,
            egress=False,
            ingress=False,
        )
        assert context.sampler is not None
        # A new context per run, so nothing is shared with the next run
        return (
            context.env,
            context.sampler,
            context.sim_id,
            lambda: None,
            context,
            None,
        )
    assert isinstance(model, LowLevelModel)
    if warmup:
        _check_warmup(warmup, until)
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.stats.configure(model.sim_id, stats)
    sampler = Sampler(seed=seed)
    arrivals = model.function(env, sampler)
    restore = _keep(env)
    try:
        for path, value in (overrides or {}).items():
            env.registry.set_exactly(path, value)
    except ValueError:
        restore()
        raise
    if warmup is not None:
        env.start_internal(_end_warmup(env, warmup))
    return env, sampler, model.sim_id, restore, None, arrivals


def _check_warmup(start: float, until: Optional[float]) -> None:
    """Refuses a warm-up that ends at or after `until`, where the statistics would
    never be reset and would cover the whole run, as the experiment refuses it.

    Args:
        start: The time the warm-up ends, in seconds.
        until: Where the run ends; None when the model's own end is used.

    Raises:
        ValueError: If `start` is at or after `until`.
    """
    if until is not None and start >= until:
        raise ValueError(
            f"the warm-up ends at {start:g} s, which is not before until "
            f"({until:g} s); the measured window is until minus the warm-up"
        )


def _keep(env: DynamicRealtimeEnvironment) -> Callable[[], None]:
    """Returns what puts every registered config back as it is now.

    The registry writes each change through to the config objects it was given, and
    a low-level model usually registers objects that live in its module. Without
    this, a variant's value or a live change in one run would be where the next run
    starts.
    """
    saved = [
        (
            config,
            copy.deepcopy(vars(config) if not isinstance(config, dict) else config),
        )
        for config in env.registry.configs().values()
    ]

    def restore() -> None:
        for config, values in saved:
            if isinstance(config, dict):
                config.clear()
                config.update(values)
            else:
                vars(config).update(values)

    return restore


def inspect_model(model: Model, overrides: Mapping[str, Any]) -> Dict[str, Any]:
    """Builds the model with `overrides` without running it, and returns its parameters.

    An experiment calls it for each design before running anything, so a bad path fails
    at once rather than after other designs have run.

    Args:
        model: A blueprint path, a builder factory or a `LowLevelModel`.
        overrides: Registry paths and the values they take.

    Returns:
        Dict[str, Any]: Every distribution and capacity by registry path.

    Raises:
        ValueError: If a path does not exist or its value is refused.
    """
    env, _, _, restore, context, _ = _build(model, 0, None, "none", overrides)
    parameters = _parameters(env)
    if context is not None:
        context.close()
    else:
        env.teardown()
    restore()
    return parameters


def run_once(
    model: Model,
    *,
    seed: int,
    until: float,
    warmup: Optional[float] = None,
    stats: str = "basic",
    overrides: Optional[Mapping[str, Any]] = None,
    stop: Any = None,
    drain: Any = None,
    windows: int = 0,
) -> RunResult:
    """
    Runs a model once, unpaced, with no ingress and no egress.

    Args:
        model: A YAML path, a builder factory or a `LowLevelModel`.
        seed: The run's seed.
        until: The simulation time the arrivals stop at, and the run too unless a
            `stop` ends it earlier or a `drain` runs on.
        warmup: The end of the warm-up in simulation seconds; None keeps the
            model's own.
        stats: The lowest statistics level the run keeps.
        overrides: Registry paths and the values they take before the clock starts.
        stop: As for `SimulationContext.run`: `{"signal": name}`,
            `{"condition": "..."}`, or for a blueprint or builder model a signal's
            name; for a `LowLevelModel`, a function of the environment returning
            the event that ends the run. None keeps a blueprint's `run.stop`.
        drain: As for `SimulationContext.run`: True, or `{"limit": duration}`.
            None keeps a blueprint's `run.drain`.
        windows: Cuts the run into this many equal windows, and resets the statistics
            after each, so that each has its own; 0 measures the run as a whole.

    Returns:
        RunResult: The statistics at the end of the run, the random streams used and
            the parameters it started with.

    Raises:
        ValueError: If an override's path does not exist or its value is refused,
            a low-level model is drained without returning its arrivals, or a
            low-level model's stop is not a function.
    """
    if isinstance(stop, str) and not isinstance(model, LowLevelModel):
        stop = {"signal": stop}
    env, sampler, sim_id, restore, context, arrivals = _build(
        model, seed, warmup, stats, overrides, until, stop, drain
    )
    parameters = _parameters(env)
    started_at = env.now
    read: List[Dict[str, Any]] = []
    if windows:
        env.start_internal(_windows(env, until, windows, read))
    try:
        if context is not None:
            # The model's own end, or the one given: until, a stop or a drain
            context.finish()
        else:
            _run_low_level(env, until, stop, drain, arrivals)
    finally:
        if context is None:
            env.teardown()
        restore()
    if windows and env.now >= until:
        # The last window ends with the run, before its own step
        read.append(env.stats.readings())
    return RunResult(
        readings=env.stats.readings(),
        streams=sampler.streams,
        sim_id=sim_id,
        parameters=parameters,
        ended_at=env.now,
        started_at=started_at,
        windows=read,
    )


def run_in_worker(model: Model, **options: Any) -> RunResult:
    """`run_once` in a process that only runs replications, which shows each warning of
    the registry once in its life.

    Args:
        model: A YAML path, a builder factory or a `LowLevelModel`.
        **options: The other arguments of `run_once`.

    Returns:
        RunResult: What the run measured.
    """
    if not any(isinstance(each, _FirstTime) for each in _REGISTRY_LOG.filters):
        _REGISTRY_LOG.addFilter(_FirstTime())
    return run_once(model, **options)


def _run_low_level(
    env: DynamicRealtimeEnvironment,
    until: float,
    stop: Any,
    drain: Any,
    arrivals: Any,
) -> None:
    """Runs a low-level model to `until`, a `stop` event, or the end of a drain."""
    if stop is not None and not callable(stop):
        raise ValueError(
            f"a low-level model's stop is a function of the environment that returns "
            f"the event to stop at, such as lambda env: env.timeout(30), not {stop!r}"
        )
    if stop is None:
        env.run(until=until)
    else:
        # Urgent, as SimPy schedules its own `until`, so no event due at `until`
        # runs before the run ends there
        horizon = schedule_urgent(env, env.internal_event(), until - env.now)
        # The run has its own end at `until`, as a run of `SimulationContext` has, so
        # the environment does not end it when no model event is left before it
        with end_is_set(env):
            env.run(until=stop(env) | horizon)
    if not drain or (stop is not None and env.now < until):
        return
    processes = list(arrivals or [])
    if not processes:
        raise ValueError(
            "a low-level model drains only when its function returns the processes "
            "that start its arrivals"
        )
    for process in processes:
        if process.is_alive:
            process.interrupt("arrivals stopped")
            process.defused = True
    drain = plain(drain)
    limit = (
        seconds(drain.get("limit"), "run.drain.limit", ends=False)
        if isinstance(drain, Mapping)
        else None
    )
    last = float("inf") if limit is None else until + limit
    while env.stats.in_system() > 0 and Environment.peek(env) < last:
        env._step_event()
    if env.stats.in_system() > 0 and last < float("inf") and env.now < last:
        env.run(until=last)


def _parameters(env: DynamicRealtimeEnvironment) -> Dict[str, Any]:
    """Every distribution and capacity by path, as plain values."""
    found: Dict[str, Any] = {}
    for path, config in env.registry.configs().items():
        if dataclasses.is_dataclass(config) and not isinstance(config, type):
            values = dataclasses.asdict(config)
            for key in ("stream", "factor"):
                values.pop(key, None)
            found[path] = {k: v for k, v in values.items() if v is not None}
        elif config:
            found[path] = dict(config)
    return found


def _windows(
    env: DynamicRealtimeEnvironment,
    until: float,
    count: int,
    read: List[Dict[str, Any]],
):
    """Keeps the statistics of each window but the last in `read`, and resets them."""
    start = env.now
    for number in range(1, count):
        end = start + (until - start) * number / count
        yield env.internal_timeout(end - env.now)
        read.append(env.stats.readings())
        env.stats.reset()


def _end_warmup(env: DynamicRealtimeEnvironment, warmup: float):
    """Resets the statistics at the end of the warm-up."""
    yield env.internal_timeout(warmup)
    env.stats.reset()
