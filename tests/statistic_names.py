"""The names that the built-in statistics publish, for the tests of the docs."""

from typing import Dict, List


def statistic_names() -> Dict[str, List[str]]:
    """Every name each level publishes, by level, found by running the statistics."""
    from desflow import (
        CapacityConfig,
        ContainerConfig,
        DynamicContainer,
        DynamicRealtimeEnvironment,
        DynamicResource,
        DynamicStore,
        SimParameter,
        Unit,
        UnitResource,
    )
    from desflow.config import STATS_LEVELS

    names: Dict[str, List[str]] = {}
    for level in STATS_LEVELS:
        env = DynamicRealtimeEnvironment(factor=0)
        env.registry.register_sim_parameter(
            SimParameter(
                sim_id="<sim_id>",
                resources={"<name>": CapacityConfig(current_cap=1, max_cap=1)},
                stores={"<name>": CapacityConfig(current_cap=1, max_cap=1)},
                containers={"<name>": ContainerConfig(current_cap=1, max_cap=1)},
            )
        )
        env.setup_stats("<sim_id>", level)
        # A resource with a breakdown, as run_breakdowns marks it, adds its readings
        DynamicResource(env, "<sim_id>", "<name>").has_breakdowns = True
        # Its readings as a resource are the same names as those above
        UnitResource(env, "<sim_id>", "<resource>", units={"<unit>": Unit()})
        DynamicStore(env, "<sim_id>", "<name>")
        DynamicContainer(env, "<sim_id>", "<name>")
        env.stats.task_queued("<task>", 0)
        env.stats.task_started("<task>", 0)
        env.stats.task_finished("<task>", 0)
        env.stats.flow_started("<arrival>")
        env.stats.task_balked("<task>", 1)
        env.stats.task_queued("<task>", 2)
        env.stats.task_reneged("<task>", 2)
        env.stats.task_queued("<task>", 3)
        env.stats.task_failed("<task>", 3)
        env.stats.flow_failed("<arrival>")
        env.stats.task_queued("<task>", 4)
        env.stats.task_started("<task>", 4)
        env.stats.task_interrupted("<task>", 4)
        env.stats.task_interrupted("<task>", 4, preempted=True)
        env.stats.task_resumed("<task>", 4)
        env.stats.task_queued("<task>", 5)
        env.stats.flow_finished("<arrival>")
        names[level] = [
            name
            for name in env.stats.readings()
            if ".resources.<resource>." not in name
        ]
        env.teardown()
    return names
