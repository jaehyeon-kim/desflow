"""The graph of a run: each part of the model with its present parameters, its readings
and its state, and the few numbers that say how the run is going."""

from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from desflow.server import readings, schemas

# The mean utilisation, in percent, from which a resource is busy and overloaded. They
# are those of the estimate; a mean only comes close to 100 as the run goes on.
_BUSY = 85.0
_OVERLOADED = 99.5
# A queue grows when its mean rises this much from each third of the run to the next,
# and at least so many wait
_RISE = 1.3
_LONG_QUEUE = 5.0


class Run(NamedTuple):
    """What the graph of a run is made of.

    Attributes:
        version: The row of the run's version.
        parameters: The version's parameters, with the run's present values.
        history: The points of each telemetry name.
        telemetry: The latest value of each name, which can be newer than the history.
        sim_ts: The simulation clock.
        active: Whether the run has not ended.
        as_estimated: Whether the run kept every value of its version, so that its
            estimates hold.
    """

    version: Mapping[str, Any]
    parameters: List[schemas.RegistryPath]
    history: Mapping[str, Mapping[str, Any]]
    telemetry: Mapping[str, Any]
    sim_ts: Optional[float]
    active: bool
    as_estimated: bool


def build(run: Run) -> schemas.RunGraph:
    """The graph of a run.

    Args:
        run: What it is made of.
    """
    explained = run.version["explain"]
    ids = {node["id"] for node in explained["graph"]["nodes"]}
    named = {
        path: name
        for path in run.history
        if (name := readings.reading(path, _sim_id(run), explained, ids)) is not None
    }
    owners = _readings(run, named)
    parameters: Dict[str, List[schemas.RegistryPath]] = {}
    for one in run.parameters:
        for node_id in one.nodes:
            parameters.setdefault(node_id, []).append(one)
    nodes = [
        _node(node, run, owners, parameters.get(node["id"], []))
        for node in explained["graph"]["nodes"]
    ]
    return schemas.RunGraph(
        sim_ts=run.sim_ts,
        active=run.active,
        nodes=nodes,
        edges=[schemas.GraphEdge(**edge) for edge in explained["graph"]["edges"]],
        parameters=[one for one in run.parameters if not one.nodes],
        readings=[
            schemas.Reading(path=path, label=path, value=_last(run, path))
            for path in sorted(set(run.history) - set(named))
        ],
        numbers=_numbers(nodes, run.active),
    )


def _sim_id(run: Run) -> str:
    return str(run.version["sim_id"])


def _last(run: Run, path: str) -> float:
    """The newest value of a telemetry name."""
    value = run.telemetry.get(path) if run.active else None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return float(run.history[path]["points"][-1][1])


# The readings of a resource, a task and so on, by the node and then by its own name
_Owners = Dict[str, Dict[str, List[Tuple[str, schemas.Reading]]]]


def _readings(run: Run, names: Mapping[str, readings.Name]) -> _Owners:
    found: _Owners = {}
    for path, named in names.items():
        if not named.nodes or not run.history[path]["points"]:
            continue
        owner, _, statistic = path.rpartition(".")
        one = schemas.Reading(
            path=path,
            label=named.label,
            unit=named.unit,
            description=named.description,
            value=_last(run, path),
        )
        own = found.setdefault(named.nodes[0], {}).setdefault(owner, [])
        own.append((statistic, one))
    return found


def _node(
    node: Mapping[str, Any],
    run: Run,
    owners: _Owners,
    parameters: List[schemas.RegistryPath],
) -> schemas.RunNode:
    listed = owners.get(node["id"], {})
    # A resource with named units has readings of its own beside those of each unit
    units = {owner: own for owner, own in listed.items() if ".stats.units." in owner}
    members = {owner: own for owner, own in listed.items() if owner not in units}
    if node["kind"] == "exit":
        together = _exit_readings(owners)
    elif len(members) > 1:
        together = _together(list(members.values()))
    else:
        together = next(iter(members.values()), [])
    values = {statistic: one.value for statistic, one in together}
    state = _state(values, members, run) if node["kind"] == "resource" else None
    return schemas.RunNode(
        id=node["id"],
        kind=node["kind"],
        label=node["label"],
        opaque=node["opaque"],
        parameters=parameters,
        readings=[one for _, one in together],
        members=[
            schemas.Member(
                name=owner.rpartition(".stats.")[2].partition(".")[2],
                readings=[one for _, one in own],
            )
            for owner, own in (units or members).items()
        ]
        if units or len(members) > 1
        else [],
        state=state,  # type: ignore[arg-type]
        results=_results(node, values, run),
    )


def _exit_readings(owners: _Owners) -> List[Tuple[str, schemas.Reading]]:
    """The entities that have finished, over every arrival."""
    finished = [
        one.value
        for node_id, members in owners.items()
        if node_id.startswith("arrival:")
        for listed in members.values()
        for statistic, one in listed
        if statistic == "finished"
    ]
    if not finished:
        return []
    label, unit, description = readings.READINGS["flows"]["finished"]
    one = schemas.Reading(
        path=None, label=label, unit=unit, description=description, value=sum(finished)
    )
    return [("finished", one)]


def _together(
    members: Sequence[List[Tuple[str, schemas.Reading]]],
) -> List[Tuple[str, schemas.Reading]]:
    """The readings of a family, such as `desk[0]` and `desk[1]`, as one: counts are
    added, a share is weighted by the units, and a longest time is the longest. A mean
    time is left out, because the members do not count the same number of tasks."""
    found: Dict[str, List[Tuple[float, schemas.Reading]]] = {}
    for member in members:
        units = next((one.value for name, one in member if name == "capacity"), 1.0)
        for statistic, one in member:
            found.setdefault(statistic, []).append((units, one))
    joined = []
    for statistic, listed in found.items():
        values = [one.value for _, one in listed]
        if listed[0][1].unit == readings.PERCENT:
            weight = sum(units for units, _ in listed)
            value = sum(u * one.value for u, one in listed) / weight if weight else 0.0
        elif statistic.endswith("_max"):
            value = max(values)
        elif listed[0][1].unit == readings.SECONDS and statistic != "downtime":
            continue
        else:
            value = sum(values)
        joined.append(
            (statistic, listed[0][1].model_copy(update={"path": None, "value": value}))
        )
    return joined


def _state(
    values: Mapping[str, float], members: Mapping[str, Any], run: Run
) -> Optional[str]:
    if not values:
        return None
    if values.get("down", 0) >= max(len(members), 1):
        return "down"
    if any(_grows(run.history.get(f"{owner}.queue_length")) for owner in members):
        return "queue growing"
    used = values.get("utilization_avg", 0.0)
    return "overloaded" if used >= _OVERLOADED else "busy" if used >= _BUSY else "ok"


def _grows(series: Optional[Mapping[str, Any]]) -> bool:
    """Whether a queue has kept getting longer over the run."""
    points = [value for _, value in series["points"]] if series else []
    third = len(points) // 3
    if third < 3:
        return False
    first, middle, last = _means(points, third)
    return (
        points[-1] >= last >= _LONG_QUEUE
        and last >= _RISE * middle
        and middle >= _RISE * first
    )


def _means(points: Sequence[float], third: int) -> Tuple[float, float, float]:
    """The means of the three thirds that end with the last point."""
    start = len(points) - 3 * third
    parts = [points[start + i * third : start + (i + 1) * third] for i in range(3)]
    first, middle, last = (sum(part) / third for part in parts)
    return first, middle, last


def _results(
    node: Mapping[str, Any], values: Mapping[str, float], run: Run
) -> List[schemas.Result]:
    """What the run measured beside what the formulas estimated."""
    if node["kind"] != "resource":
        return []
    estimate: Mapping[str, Any] = next(
        (r for r in run.version["explain"]["resources"] if r["name"] == node["label"]),
        {},
    )
    found = []
    for statistic, key, scale in (
        ("utilization_avg", "utilization", 100.0),
        ("queue_length_avg", "queue_length", 1.0),
    ):
        if statistic not in values:
            continue
        label, unit, description = readings.READINGS["resources"][statistic]
        expected = estimate.get(key) if run.as_estimated else None
        found.append(
            schemas.Result(
                label=label,
                unit=unit,
                description=description,
                estimate=None if expected is None else expected * scale,
                measured=values[statistic],
            )
        )
    return found


def _numbers(nodes: Sequence[schemas.RunNode], active: bool) -> List[schemas.RunNumber]:
    """The few numbers that say how a run is going."""
    found = []
    arrivals = [node for node in nodes if node.kind == "arrival"]
    now = "now" if active else "at the end"
    for label, note in (("Finished", "through the model"), ("In the system", now)):
        values = [r.value for n in arrivals for r in n.readings if r.label == label]
        if any(node.readings for node in arrivals):
            found.append(
                schemas.RunNumber(label=label, value=sum(values), unit="", note=note)
            )
    for label, reading in (
        ("Busiest resource", "Mean utilisation"),
        ("Longest mean wait", "Mean wait"),
    ):
        candidates = [
            (one.value, one.unit, node)
            for node in nodes
            for one in node.readings
            if one.label == reading
        ]
        if candidates:
            value, unit, node = max(candidates, key=lambda one: one[0])
            found.append(
                schemas.RunNumber(
                    label=label, value=value, unit=unit, note=node.label, node=node.id
                )
            )
    return found


def busiest(telemetry: Mapping[str, Any]) -> Optional[schemas.Busiest]:
    """The resource of a run with the highest mean utilisation, from the latest value of
    each telemetry name.

    Args:
        telemetry: The values by name.
    """
    found: List[Tuple[float, str, float]] = []
    for path, value in telemetry.items():
        head, _, statistic = path.rpartition(".")
        _, inside, name = head.partition(".stats.resources.")
        if inside and statistic == "utilization_avg" and type(value) in (int, float):
            queue = telemetry.get(f"{head}.queue_length") or 0
            found.append((float(value), name, float(queue)))
    if not found:
        return None
    used, name, queue = max(found)
    return schemas.Busiest(name=name, utilization=used, queue_length=queue)
