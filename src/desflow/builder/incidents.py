"""Incidents: faults that come at random, last for a drawn time, and end.

`run_incident` is a SimPy process any API can start. It draws the time to the next
start, applies the fault to its targets, draws how long it lasts, takes the fault back,
and repeats. Each start and each end publishes a ground-truth record for every target.
The builder's `add_incident` and a YAML `incidents` section start it for you.
"""

from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generator,
    Iterator,
    List,
    Mapping,
    Optional,
    Tuple,
)

from simpy.events import Event

from desflow.core.environment import schedule_urgent
from desflow.core.registry import ParamRejected, is_level, with_entries
from desflow.core.sampler import Sampler
from desflow.internal import FaultEvent
from desflow.models.params import IncidentConfig, check_incident_advances
from desflow.utils import mean_note, suggestion
from desflow.values.models import has_generator

if TYPE_CHECKING:
    from desflow.core.registry import ParamChange, SimulationRegistry

# The starts at one instant before the run is refused: no check at load covers every
# distribution whose draws are all 0
MAX_STARTS_AT_ONE_INSTANT = 10_000


def run_incident(
    env: Any,
    sim_id: str,
    name: str,
    incident: IncidentConfig,
    sampler: Sampler,
    evaluate: Optional[Callable[[Any], Any]] = None,
) -> Generator[Any, Any, None]:
    """
    Starts and ends one incident again and again, for as long as the run lasts.

    The two times are read from the registry, at `<sim_id>.incidents.<name>.every` and
    `.lasts`, which a `SimParameter`'s `incidents` registers, so they can change during
    the run; a change applies from the next draw. `<sim_id>.incidents.<name>.active`
    turns the incident off and on: off ends one that is going on, and on draws a new
    time to the next start.

    Each start and each end publishes a ground-truth record for every target it takes,
    `{"incident": name, "phase": "start"}` or `"end"` with the incident's `record`. The
    changes of a `value` have the source `"scenario"`. A path that something else
    changes while the incident lasts keeps that change at the end.

    Start it with `env.start_internal(...)`: the wait for the next start then does not
    keep a run going in which nothing else is left to happen.

    Args:
        env: The environment.
        sim_id: The first part of the registry paths.
        name: The incident's name.
        incident: What the incident does and to which targets.
        sampler: The sampler the times are drawn with.
        evaluate: Evaluates a `value` or `record` that holds a generator; the builder
            and YAML pass the run's value runtime.

    Raises:
        ValueError: At a start, if `every` and `lasts` both always give 0, or the
            incident has started 10,000 times at one instant.
        ParamRejected: At a start, if a target refuses the value.
    """
    yield from _Incident(env, sim_id, name, incident, sampler, evaluate).run()


class _Incident:
    """One incident in one run."""

    def __init__(
        self,
        env: Any,
        sim_id: str,
        name: str,
        incident: IncidentConfig,
        sampler: Sampler,
        evaluate: Optional[Callable[[Any], Any]],
    ):
        self._env = env
        self._path = f"{sim_id}.incidents.{name}"
        self._name = name
        self._incident = incident
        self._sampler = sampler
        self._evaluate = evaluate
        # The event the process waits for: a timer that ran out, or a switch
        self._wake: Event = env.internal_event()
        # The value each target goes back to, without those changed meanwhile
        self._kept: Dict[str, Any] = {}
        self._writing = False

    def run(self) -> Generator[Any, Any, None]:
        """Waits, starts and ends the incident, over and over."""
        env, registry = self._env, self._env.registry
        registry.on_change.append(self._changed)
        starts, last_start = 0, None
        while True:
            if not registry.get(f"{self._path}.active").value:
                self._wake = env.internal_event()
                yield self._wake
                continue
            every = registry.get_config(f"{self._path}.every")
            lasts = registry.get_config(f"{self._path}.lasts")
            # The times can change during the run, so each start checks that the two
            # of them move the clock
            check_incident_advances(every, lasts, f"incident '{self._name}'")
            if not (yield from self._wait(self._sampler.sample(every), internal=True)):
                continue
            if not registry.get(f"{self._path}.active").value:
                continue  # turned off at the very time of its start
            starts = starts + 1 if env.now == last_start else 1
            last_start = env.now
            if starts >= MAX_STARTS_AT_ONE_INSTANT:
                raise ValueError(
                    f"incident '{self._name}': it started "
                    f"{MAX_STARTS_AT_ONE_INSTANT} times at time {env.now:g}, so the "
                    f"clock does not move; give every or lasts a time above 0"
                )
            targets = self._targets()
            self._start(targets)
            # A model event: the end of an incident can let a task go on
            yield from self._wait(self._sampler.sample(lasts), internal=False)
            self._end(targets)

    def _wait(self, delay: float, internal: bool) -> Generator[Any, Any, bool]:
        """Waits for a time, or until the incident is turned off.

        Args:
            delay: The time, in seconds.
            internal: Whether the timer is an event of desflow's own, which does not
                keep a run going.

        Returns:
            bool: Whether the time passed.
        """
        env = self._env
        # The wake is an event of the same kind as the timer, so a run does not end
        # between the two
        wake = self._wake = env.internal_event() if internal else FaultEvent(env)
        passed = False

        def ring(_event: Any) -> None:
            nonlocal passed
            if not wake.triggered:
                passed = True
                schedule_urgent(env, wake)

        timer = env.internal_event() if internal else FaultEvent(env)
        # Urgent, as a scenario step is: the fault applies before the other events of
        # its time
        schedule_urgent(env, timer, delay).callbacks.append(ring)
        yield wake
        if not passed:
            # Turned off early: the timer that is still queued keeps no run going
            timer._desflow_internal = True
        return passed

    def _changed(self, change: "ParamChange") -> None:
        """Notes a change by something else: the switch, or a target now its own."""
        if change.path == f"{self._path}.active":
            if change.changed and not self._wake.triggered:
                schedule_urgent(self._env, self._wake)
        elif self._writing or change.source == "split" or change.path not in self._kept:
            return  # a split writes its own change once more, and no task made it
        elif change.key is not None:
            # The other keys of the mapping still go back
            kept = self._kept[change.path]
            # A key that was removed is not in the new mapping, and stays removed
            entry = {change.key: change.new.get(change.key)}
            self._kept[change.path] = with_entries(kept, entry)
        else:
            del self._kept[change.path]

    def _targets(self) -> List[str]:
        """The targets this start takes, in the order they are written."""
        targets, hits = self._incident.targets, self._incident.hits
        if hits is None or hits == len(targets):
            return list(targets)
        rng = self._sampler.generator(f"incidents.{self._name}.hits")
        if rng is None:
            return list(targets[:hits])
        taken = sorted(rng.choice(len(targets), size=hits, replace=False))
        return [targets[index] for index in taken]

    def _start(self, targets: List[str]) -> None:
        """Applies the fault to the targets."""
        factor = self._incident.factor
        if factor is not None:
            for path in targets:
                self._env.registry.get_config(path).factor = factor
                self._publish("start", path, 1.0, factor)
            return
        value = self._evaluated(self._incident.value)
        for path in targets:
            old = self._env.registry.get(path).value
            self._kept[path] = old
            self._write(path, value, refuse=True)
            self._publish("start", path, old, self._env.registry.get(path).value)

    def _end(self, targets: List[str]) -> None:
        """Takes the fault back from the targets."""
        factor = self._incident.factor
        if factor is not None:
            for path in targets:
                self._env.registry.get_config(path).factor = 1.0
                self._publish("end", path, factor, 1.0)
            return
        for path in targets:
            held = self._env.registry.get(path)
            before = held.value
            if path in self._kept:
                # Refused, and logged, when a change to another path meanwhile made
                # the earlier value one that no longer fits
                self._write(path, self._kept.pop(path), refuse=False)
            self._publish("end", path, before, held.value)

    def _write(self, path: str, value: Any, refuse: bool) -> None:
        """Sets a target, with a mark that the change is the incident's own."""
        registry = self._env.registry
        self._writing = True
        # The record published after it stands for the one of a delivery fault's rate
        self._env.labels_change = True
        try:
            if refuse:
                registry.change(path, value, source="scenario")
            else:
                registry.update(path, value, source="scenario")
        finally:
            self._writing = False
            self._env.labels_change = False

    def _publish(self, phase: str, path: str, old: Any, new: Any) -> None:
        """Publishes the ground-truth record of one target."""
        record = self._evaluated(self._incident.record or {})
        label = {"incident": self._name, "phase": phase, **record}
        self._env.publish_label(label, path=path, old=old, new=new)

    def _evaluated(self, value: Any) -> Any:
        """A `value` or `record` with its generators evaluated now."""
        if self._evaluate is not None and has_generator(value):
            return self._evaluate(value)
        return value


def incident_problems(
    sim_id: str,
    incidents: Mapping[str, IncidentConfig],
    scratch: Callable[[], "SimulationRegistry"],
    is_member: Callable[[str], bool],
) -> Iterator[Tuple[str, Tuple[Any, ...], str]]:
    """What is wrong with the targets of a model's incidents, for a message of the
    caller's own form.

    Args:
        sim_id: The model's `sim_id`.
        incidents: The incidents, by name.
        scratch: Builds a registry with the paths and the values a run starts with.
        is_member: Whether a path names an attribute of a member of a family.

    Yields:
        Tuple[str, Tuple[Any, ...], str]: The incident's name, the place in it, such as
            `("targets", 0)`, and the problem.
    """
    if not incidents:
        return
    registry = scratch()
    taken: List[Tuple[str, str]] = []
    for name, incident in incidents.items():
        for index, path in enumerate(incident.targets):
            problem = _target_problem(sim_id, incident, registry, path, is_member)
            for other, others in taken:
                if problem is None and _overlap(path, others):
                    problem = (
                        f"'{path}' is a target of incident '{other}' too, and two "
                        f"incidents on one target would undo each other"
                        if path == others
                        else f"'{path}' and '{others}', a target of incident "
                        f"'{other}', are one distribution, so they would change it "
                        f"together"
                    )
            if problem is not None:
                yield name, ("targets", index), problem
                continue
            if incident.factor is None and not has_generator(incident.value):
                try:
                    scratch().set_exactly(path, incident.value)
                except ParamRejected as exc:
                    yield name, ("value",), exc.reason
        taken += [(name, path) for path in incident.targets]


def _target_problem(
    sim_id: str,
    incident: IncidentConfig,
    registry: "SimulationRegistry",
    path: str,
    is_member: Callable[[str], bool],
) -> Optional[str]:
    """Why an incident cannot take a target, or None."""
    if path.startswith(f"{sim_id}.incidents."):
        return (
            f"'{path}' is a path of an incident, which another cannot change; a "
            f"scenario step can"
        )
    if is_member(path):
        return (
            f"'{path}' is a path of a member of a family, which may not exist when "
            f"the incident starts"
        )
    timed = [
        each
        for each in registry.configs()
        if each.startswith((f"{sim_id}.service.", f"{sim_id}.arrival."))
    ]
    whole = path.rpartition(".")[0]
    if incident.factor is not None:
        if path in timed:
            return None
        if whole in timed:
            return (
                f"factor multiplies the times of a whole distribution: write "
                f"'{whole}', or give a value for '{path}'"
            )
        return (
            f"factor multiplies the times of a service or an arrival, and '{path}' is "
            f"not one" + suggestion(path, timed)
        )
    if path in timed:
        return (
            f"'{path}' is a whole distribution: give a factor, or write one of its "
            f"parameters, such as "
            + next(repr(p) for p in registry.paths() if p.startswith(f"{path}."))
        )
    if path.endswith(".max_cap") and path in registry.paths():
        return (
            f"'{path}' limits current_cap, which would stay lowered after the incident; "
            f"set '{path.removesuffix('max_cap')}current_cap'"
        )
    if path not in registry.paths():
        return f"'{path}' is not a registry path" + (
            mean_note(path, registry.paths()) or suggestion(path, registry.paths())
        )
    if is_level(registry, path):
        return (
            f"'{path}' is what the container holds, which the model changes all the "
            f"time, so there is no value to go back to; use a scenario step"
        )
    return None


def _overlap(one: str, other: str) -> bool:
    """Whether two targets are one path, or a distribution and one of its parameters."""
    return other in (one, one.rpartition(".")[0]) or one == other.rpartition(".")[0]
