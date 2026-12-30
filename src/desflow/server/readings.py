"""The names of parameters and readings in words: what each is called, its unit, what it
means, and which parts of the model's graph it belongs to.

They are worked out from the form of a path (`core/registry.py`, `core/statistics.py`)
and the stored graph when a view is read, so versions stored by an earlier server have
them too.
"""

from typing import Any, Collection, Dict, List, Mapping, NamedTuple, Optional, Tuple

SECONDS = "s"
PER_SECOND = "per second"
UNITS = "units"
PERCENT = "%"


class Name(NamedTuple):
    """A parameter or a reading in words.

    Attributes:
        label: What it is called, such as `Mean service time`.
        unit: Its unit, such as `s`; "" for a plain number.
        description: What it means, in one sentence; "" when nothing is known.
        nodes: The ids of the graph's nodes it belongs to.
    """

    label: str
    unit: str
    description: str
    nodes: List[str]


_Words = Tuple[str, str, str]


def _times(what: str, rate: str) -> Dict[str, _Words]:
    """The parameters of a distribution of times, where `what` names the time, such as
    `gap`, and `rate` says what a rate counts."""
    one = what[0].upper() + what[1:]
    return {
        "rate": ("Rate", PER_SECOND, f"{rate} The mean {what} is 1 divided by it."),
        "mean": (f"Mean {what}", SECONDS, f"The mean {what}."),
        "std": (
            f"Spread of the {what}",
            SECONDS,
            f"The standard deviation of the {what}.",
        ),
        "value": (one, SECONDS, f"The {what}, the same each time."),
        "low": (f"Shortest {what}", SECONDS, f"The {what} is never below it."),
        "mode": (f"Most likely {what}", SECONDS, f"The most likely {what}."),
        "high": (f"Longest {what}", SECONDS, f"The {what} is never above it."),
        "p": ("Chance", "", f"The mean {what} is 1 divided by it."),
        "shape": ("Shape", "", f"The shape of the distribution of the {what}."),
        "scale": (
            "Scale",
            SECONDS,
            f"The {what} grows in proportion to it.",
        ),
    }


_CAPACITY: Dict[str, Dict[str, _Words]] = {
    "resources": {
        "current_cap": ("Units", UNITS, "How many tasks can use it at the same time."),
        "max_cap": ("Most units", UNITS, "The units cannot be set above it."),
        "queue_limit": (
            "Queue limit",
            "waiting",
            "A task that comes when so many wait does not join the queue.",
        ),
    },
    "stores": {
        "current_cap": ("Room", "items", "How many items it can hold."),
        "max_cap": ("Most room", "items", "The room cannot be set above it."),
    },
    "containers": {
        "current_cap": ("Room", "", "How much it can hold."),
        "max_cap": ("Most room", "", "The room cannot be set above it."),
        "level": ("Level", "", "How much it holds."),
    },
}
# The parameters of a named unit, whose label says which unit it is
_UNIT: Dict[str, _Words] = {
    "speed": (
        "Speed of {unit}",
        "",
        "How fast {unit} works: at 2, a service takes half of its time.",
    ),
    "on_duty": (
        "{unit} on duty",
        "",
        "Whether {unit} takes work. One that goes off duty ends the work it has.",
    ),
}
_TIMES = {
    "arrival": _times("gap", "How many arrive each second on average."),
    "service": _times("service time", "How many a busy unit finishes each second."),
    "time_to_failure": _times("time to failure", "How often it fails."),
    "repair": _times("repair time", "How many repairs end each second."),
    "every": _times("time between incidents", "How often one starts."),
    "lasts": _times("time an incident lasts", "How many end each second."),
}

_COUNTS: Dict[str, _Words] = {
    "finished": ("Finished", "", "How many have finished."),
    "started": ("Started", "", "How many have started."),
    "in_system": ("In the system", "", "How many have started and not ended."),
    "in_progress": ("In progress", "", "How many wait or are served now."),
    "failed": ("Failed", "", "How many have failed."),
    "balked": ("Turned away", "", "How many left without joining the queue."),
    "reneged": ("Gave up", "", "How many left the queue before their turn."),
    "interrupted": ("Interrupted", "", "How many were interrupted."),
    "preempted": ("Preempted", "", "How many lost their unit to a more urgent task."),
    "resumed": ("Resumed", "", "How many went on after an interruption."),
}
_HOLDER: Dict[str, _Words] = {
    "capacity": ("Room", "", "How much it can hold now."),
    "level": ("Level", "", "How much it holds now."),
    "level_avg": ("Mean level", "", "The level, averaged over time."),
    "getters_waiting": ("Waiting to take", "", "How many wait to take from it."),
    "putters_waiting": ("Waiting to put", "", "How many wait to put into it."),
}


def _measured(name: str, what: str) -> Dict[str, _Words]:
    """The readings of a time a task measures, such as `wait`."""
    found: Dict[str, _Words] = {
        f"{name}_mean": (f"Mean {what}", SECONDS, f"The mean {what} so far."),
        f"{name}_max": (f"Longest {what}", SECONDS, f"The longest {what} so far."),
    }
    for percent in (50, 95, 99):
        found[f"{name}_p{percent}"] = (
            f"{percent}% {what}",
            SECONDS,
            f"{percent} percent of the times so far are not above it.",
        )
    return found


READINGS: Dict[str, Dict[str, _Words]] = {
    "resources": {
        "capacity": ("Units", UNITS, "How many tasks can use it at the same time now."),
        "in_use": ("Busy units", UNITS, "How many units are in use now."),
        "queue_length": ("Waiting", "", "How many wait for a unit now."),
        "queue_length_avg": ("Mean waiting", "", "The queue, averaged over time."),
        "utilization": ("Utilisation", PERCENT, "The share of its units in use now."),
        "utilization_avg": (
            "Mean utilisation",
            PERCENT,
            "The share of its units in use, averaged over time.",
        ),
        "down": ("Down", "", "1 while it is broken down, 0 while it works."),
        "downtime": ("Time down", SECONDS, "How long it has been broken down."),
        "failures": ("Breakdowns", "", "How many times it has broken down."),
    },
    "units": {
        "capacity": ("On duty", "", "1 while it takes work, 0 while it is off duty."),
        "in_use": ("Busy", "", "1 while it works, 0 while it is free."),
        "utilization": ("Utilisation", PERCENT, "100 while it works, 0 while not."),
        "utilization_avg": (
            "Mean utilisation",
            PERCENT,
            "The share of its time on duty in which it works.",
        ),
        "finished": ("Finished", "", "How many tasks it has finished."),
    },
    "stores": _HOLDER,
    "containers": _HOLDER,
    "tasks": {
        **{name: words for name, words in _COUNTS.items() if name[-6:] != "system"},
        **_measured("wait", "wait"),
        **_measured("service", "service time"),
    },
    "flows": {
        name: _COUNTS[name] for name in ("finished", "started", "in_system", "failed")
    },
}

# The kind of node that a part of a path names
_NODE_KINDS = {
    "arrival": "arrival",
    "resources": "resource",
    "units": "resource",
    "breakdown": "resource",
    "stores": "store",
    "containers": "container",
    "tasks": "task",
    "flows": "arrival",  # a flow belongs to the arrival that starts it
}


def parameter(path: str, sim_id: str, explained: Optional[Mapping[str, Any]]) -> Name:
    """A parameter in words.

    Args:
        path: Its registry path, such as `Shop.resources.packers.current_cap`.
        sim_id: The model's sim id.
        explained: The version's explanation, or None when it has none.
    """
    kind, _, rest = path[len(sim_id) + 1 :].partition(".")
    if kind == "variables":
        return Name(rest, "", "A variable of the model.", [])
    owner, _, attr = rest.rpartition(".")
    words = _CAPACITY.get(kind, {}).get(attr)
    resource, inside, unit = owner.rpartition(".units.")
    if kind == "resources" and inside and attr in _UNIT:
        label, measure, description = _UNIT[attr]
        words = (label.format(unit=unit), measure, description.format(unit=unit))
        owner = resource
    if kind == "incidents" and attr == "active":
        words = ("On", "", f"Whether the incident {owner} happens.")
    elif kind in ("breakdown", "incidents"):
        owner, _, part = owner.rpartition(".")
        words = _TIMES[part].get(attr) if part in _TIMES else None
        if words is not None and attr in ("rate", "p", "shape", "scale"):
            # Both times of a breakdown or an incident have one, so the label says which
            what = {
                "every": "time between incidents",
                "lasts": "time an incident lasts",
            }.get(part, part.replace("_", " "))
            words = (f"{words[0]} of the {what}", *words[1:])
    elif kind in _TIMES:
        words = _TIMES[kind].get(attr)
    if words is None:
        words = (attr or rest, "", "")
    return Name(*words, _nodes(kind, owner, explained))


def reading(
    path: str,
    sim_id: Optional[str],
    explained: Optional[Mapping[str, Any]],
    known: Optional[Collection[str]] = None,
) -> Optional[Name]:
    """A built-in statistic in words, or None for a reading the model publishes itself.

    Args:
        path: The name of the telemetry, such as
            `Shop.stats.resources.packers.queue_length`.
        sim_id: The model's sim id, or None when it is not known.
        explained: The version's explanation, or None when it has none.
        known: The ids of the graph's nodes, for a caller that asks for many readings.
    """
    prefix = f"{sim_id}.stats."
    if sim_id is None or not path.startswith(prefix):
        return None
    kind, _, rest = path[len(prefix) :].partition(".")
    owner, _, statistic = rest.rpartition(".")
    words = READINGS.get(kind, {}).get(statistic)
    if words is None or not owner:
        return None
    if kind == "units":
        owner = owner.rpartition(".")[0]  # the unit's resource
    return Name(*words, _nodes(kind, owner, explained, known))


def _nodes(
    kind: str,
    owner: str,
    explained: Optional[Mapping[str, Any]],
    known: Optional[Collection[str]] = None,
) -> List[str]:
    """The graph's nodes that a path belongs to. A service belongs to each task that
    has it, and a member of a family, such as `desk[3]`, to the family's node."""
    nodes = explained["graph"]["nodes"] if explained else []
    if kind == "service":
        return [one["id"] for one in nodes if one.get("service") == owner]
    if kind not in _NODE_KINDS:
        return []
    if known is None:
        known = {one["id"] for one in nodes}
    family = owner.rpartition("[")[0] if owner.endswith("]") else owner
    for name in (owner, family):
        if f"{_NODE_KINDS[kind]}:{name}" in known:
            return [f"{_NODE_KINDS[kind]}:{name}"]
    return []
