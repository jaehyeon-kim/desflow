"""A low-level model as one object: `LowLevelModel`, and what a run of one needs.

A low-level model is a function that registers its parameters, makes its resources and
starts its processes. `SimulationContext.add_low_level` runs such a function as the
model of a context, and `analysis` runs a `LowLevelModel` without a context.
"""

import copy
import gc
import inspect
import threading
import weakref
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Optional

import simpy

from desflow.core.environment import DynamicRealtimeEnvironment
from desflow.core.registry import SimulationRegistry
from desflow.core.sampler import Sampler
from desflow.models.split import Split
from desflow.utils import checked_factor

LowLevelFunction = Callable[[DynamicRealtimeEnvironment, Sampler], Any]

# The registry of the open run that changes each config, by the id of the config
_IN_USE: Dict[int, "weakref.ref[SimulationRegistry]"] = {}
_IN_USE_LOCK = threading.Lock()


@dataclass(frozen=True)
class LowLevelModel:
    """
    A model written with the low-level API, for `replicate`, `run_experiment` and the
    `desflow` commands, which find one at the top level of a Python file.

    Attributes:
        function (Callable): Called as `function(env, sampler)` once per run. It
            registers the parameters, builds the resources and starts the processes,
            and draws every random number from `sampler`. The runner sets up the
            statistics. The function can set up sinks with `env.setup_egress` and
            ingress with `env.setup_ingress`, which start in `desflow run` and on the
            server; a replication, an experiment, a check and a preview leave them
            out. To be drained, it returns the
            processes that start its arrivals, which a drain interrupts at `until`,
            and reports its entities with `env.stats.flow_started` and
            `flow_finished`, so the drain knows when the model is empty.
        sim_id (str): The sim id the parameters are registered under, which the
            statistics' names start with.
        factor (Optional[float]): Real seconds for one simulated second, for
            `desflow run` and a run of the server; 0 runs as fast as the computer can.
            When it is None the run keeps pace with the clock on the wall, or, with a
            `split`, runs as fast as it can.
        split (Optional[Split]): Divides the model into several runs that go on in step.
            The function divides its processes with `part()`.

    Raises:
        ValueError: If `factor` is below 0 or not a number.
    """

    function: LowLevelFunction
    sim_id: str
    factor: Optional[float] = None
    split: Optional[Split] = None

    def __post_init__(self) -> None:
        if self.factor is not None:
            checked_factor(self.factor)


def call_model(
    function: LowLevelFunction,
    env: DynamicRealtimeEnvironment,
    sampler: Sampler,
    sinks: bool = False,
    ingress: bool = False,
) -> Any:
    """Calls a low-level model's function, and returns what it returned.

    Args:
        function: The model's function.
        env: The environment of the run.
        sampler: The sampler of the run.
        sinks: Whether the function's own `env.setup_egress` starts its sinks. A study,
            a check and a preview leave them out, as they do those of a context.
        ingress: Whether its own `env.setup_ingress` starts its ingress.

    Raises:
        ValueError: If the function contains a `yield`, so a call would run none of it.
    """
    if inspect.isgeneratorfunction(function):
        raise ValueError(
            "a low-level model's function contains yield, so calling it builds "
            "nothing; put the yield in a function of its own and start that one with "
            "env.process(...)"
        )
    env._has_sinks, env._has_ingress = sinks, ingress
    try:
        return function(env, sampler)
    finally:
        env._has_sinks = env._has_ingress = True


def arrival_processes(returned: Any) -> List[simpy.Process]:
    """The processes that a low-level model's function returned, which a drain stops.

    Args:
        returned: What the function returned.

    Raises:
        ValueError: If it returned none, or something other than processes.
    """
    if isinstance(returned, simpy.Process):
        return [returned]
    processes = list(returned) if isinstance(returned, Iterable) else []
    if not processes or not all(isinstance(p, simpy.Process) for p in processes):
        raise ValueError(
            "a low-level model drains only when its function returns the processes "
            "that start its arrivals"
        )
    return processes


def keep_configs(registry: SimulationRegistry) -> Callable[[], None]:
    """Returns what puts every registered config back as it is now.

    The registry writes each change through to the config objects it was given, and
    a low-level model usually registers objects that live in its module. Without
    this, a variant's value or a live change in one run would be where the next run
    starts.

    Args:
        registry: The registry of the run.

    Raises:
        ValueError: If another run that is still open changes the same objects.
    """
    configs = list(registry.configs().values())
    _hold(configs, registry)
    # A config that another one holds, such as the time of an incident, stays the
    # model's own object, because the memo names it as its own copy
    copied = {id(config): config for config in configs}
    try:
        saved = [
            (
                config,
                {
                    name: copy.deepcopy(value, copied)
                    for name, value in (
                        config if isinstance(config, dict) else vars(config)
                    ).items()
                },
            )
            for config in configs
        ]
    except BaseException:
        # No restore reaches the caller, so nothing else would end the hold
        _release(configs, registry)
        raise

    def restore() -> None:
        # Held until the end, or a run in another thread would keep the changed values
        try:
            for config, values in saved:
                if isinstance(config, dict):
                    config.clear()
                    config.update(values)
                else:
                    vars(config).update(values)
        finally:
            _release(configs, registry)

    return restore


def _hold(configs: List[Any], registry: SimulationRegistry) -> None:
    """Marks the configs as changed by the run of `registry`, until `_release`."""

    def shared() -> bool:
        held = [_IN_USE[id(config)]() for config in configs if id(config) in _IN_USE]
        return any(other is not None and other is not registry for other in held)

    with _IN_USE_LOCK:
        if shared():
            # A run that was dropped without close() may only wait to be collected
            gc.collect()
            if shared():
                raise ValueError(
                    "another run of this low-level model is still open in this "
                    "process, and both would change the same parameter objects; "
                    "close it first, or create the SimParameter inside the model's "
                    "function, so that each run has its own"
                )
        for key in [key for key, held in _IN_USE.items() if held() is None]:
            del _IN_USE[key]
        for config in configs:
            _IN_USE[id(config)] = weakref.ref(registry)


def _release(configs: List[Any], registry: SimulationRegistry) -> None:
    """Ends what `_hold` marked."""
    with _IN_USE_LOCK:
        for config in configs:
            held = _IN_USE.get(id(config))
            if held is not None and held() is registry:
                del _IN_USE[id(config)]


def declared_registry(function: LowLevelFunction) -> SimulationRegistry:
    """The registry that a low-level model's function fills, with copies of the
    configs, so a check that changes a value leaves the model as it is.

    It calls the function in an environment whose clock never moves, so no process
    of the model runs.

    Args:
        function: The model's function.
    """
    env = DynamicRealtimeEnvironment(factor=0.0)
    call_model(function, env, Sampler(seed=0))
    env.registry.copy_configs()
    return env.registry
