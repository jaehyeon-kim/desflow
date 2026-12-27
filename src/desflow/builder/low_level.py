"""A low-level model as one object: `LowLevelModel`, and what a run of one needs.

A low-level model is a function that registers its parameters, makes its resources and
starts its processes. `SimulationContext.add_low_level` runs such a function as the
model of a context, and `analysis` runs a `LowLevelModel` without a context.
"""

import copy
from dataclasses import dataclass
from typing import Any, Callable, List

import simpy

from desflow.core.environment import DynamicRealtimeEnvironment
from desflow.core.registry import SimulationRegistry
from desflow.core.sampler import Sampler

LowLevelFunction = Callable[[DynamicRealtimeEnvironment, Sampler], Any]


@dataclass(frozen=True)
class LowLevelModel:
    """
    A model written with the low-level API, for `replicate`, `run_experiment` and the
    `desflow` commands, which find one at the top level of a Python file.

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

    function: LowLevelFunction
    sim_id: str


def arrival_processes(returned: Any) -> List[simpy.Process]:
    """The processes that a low-level model's function returned, which a drain stops.

    Args:
        returned: What the function returned.

    Raises:
        ValueError: If it returned none.
    """
    processes = list(returned or [])
    if not processes:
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
    """
    saved = [
        (
            config,
            copy.deepcopy(vars(config) if not isinstance(config, dict) else config),
        )
        for config in registry.configs().values()
    ]

    def restore() -> None:
        for config, values in saved:
            if isinstance(config, dict):
                config.clear()
                config.update(values)
            else:
                vars(config).update(values)

    return restore


def declared_registry(function: LowLevelFunction) -> SimulationRegistry:
    """The registry that a low-level model's function fills, with copies of the
    configs, so a check that changes a value leaves the model as it is.

    It calls the function in an environment whose clock never moves, so no process
    of the model runs.

    Args:
        function: The model's function.
    """
    env = DynamicRealtimeEnvironment(factor=0.0)
    function(env, Sampler(seed=0))
    env.registry.copy_configs()
    return env.registry
