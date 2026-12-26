"""The visits of entities to the tasks of a run, as spans of time.

A published event cannot give them: its key may be another than the entity's, a task may
publish none, and no event says that an entity has left. So the environment keeps a
`Visits` when one of its sinks sets `takes_visits`, and that sink alone receives the
records made here, each at the end of the span it describes.
"""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

if TYPE_CHECKING:
    from desflow.core.environment import DynamicRealtimeEnvironment
    from desflow.models.flow import Entity

# The phases of a task, by what the statistics are told
_PHASES = {
    "queued": "wait",
    "started": "service",
    "interrupted": "wait",
    "resumed": "service",
}


@dataclass
class _Entry:
    """An entity in the model."""

    key: str
    arrival: str
    start: float


@dataclass
class _Work:
    """A running task instance.

    Attributes:
        visit: The number of the entity's visit to the model.
        entry: The entity.
        start: When the instance began.
        phases: The waits and services that have ended, with their times.
        phase: The wait or service that goes on, with its start.
        status: How the instance ended, once the statistics were told.
    """

    visit: int
    entry: _Entry
    start: float
    phases: List[Tuple[str, float, float]] = field(default_factory=list)
    phase: Optional[Tuple[str, float]] = None
    status: Optional[str] = None


class Visits:
    """Publishes one record for each entity that leaves and each task that ends.

    Args:
        env: The run's environment.
    """

    def __init__(self, env: "DynamicRealtimeEnvironment") -> None:
        self._env = env
        self._count = 0
        self._entries: Dict[int, _Entry] = {}
        self._work: Dict[Tuple[str, Any], _Work] = {}

    def entered(self, entity: "Entity") -> None:
        """Notes that an entity came into the model.

        Args:
            entity: The entity.
        """
        self._count += 1
        entity.visit = self._count
        self._entries[self._count] = _Entry(
            str(entity.key), entity.arrival, self._env.now
        )

    def left(self, entity: "Entity", status: str) -> None:
        """Publishes the visit of an entity whose flow has ended.

        Args:
            entity: The entity.
            status: `finished`, `failed` or `ended`.
        """
        entry = self._entries.pop(entity.visit, None)
        if entry is not None:
            self._publish(entity.visit, entry, entry.start, status)

    def began(self, task: str, instance: Any, entity: "Entity") -> None:
        """Notes that a task instance began.

        Args:
            task: The task's name.
            instance: Its instance id.
            entity: The entity it works on.
        """
        # A child flow can go on after its entity has left
        entry = self._entries.get(entity.visit) or _Entry(
            str(entity.key), entity.arrival, self._env.now
        )
        self._work[(task, instance)] = _Work(entity.visit, entry, self._env.now)

    def told(self, what: str, task: str, instance: Any) -> None:
        """Takes what the statistics are told about a task instance.

        Args:
            what: `queued`, `started`, `interrupted`, `resumed`, or how it ended.
            task: The task's name.
            instance: Its instance id.
        """
        work = self._work.get((task, instance))
        if work is None:
            return
        self._end_phase(work)
        if what in _PHASES:
            work.phase = (_PHASES[what], self._env.now)
        else:
            work.status = what

    def ended(self, task: str, instance: Any, status: str = "ended") -> None:
        """Publishes a task instance that ended.

        Args:
            task: The task's name.
            instance: Its instance id.
            status: How it ended, when the statistics were not told.
        """
        work = self._work.pop((task, instance), None)
        if work is None:
            return
        self._end_phase(work)
        self._publish(
            work.visit,
            work.entry,
            work.start,
            work.status or status,
            task,
            instance,
            work.phases,
        )

    def close(self) -> None:
        """Publishes what goes on when the run ends, as `unfinished`."""
        for task, instance in list(self._work):
            self.ended(task, instance, "unfinished")
        for visit, entry in self._entries.items():
            self._publish(visit, entry, entry.start, "unfinished")
        self._entries = {}

    def _end_phase(self, work: _Work) -> None:
        if work.phase is None:
            return
        (name, start), work.phase = work.phase, None
        # A wait of no time is left out: the unit was free
        if self._env.now > start:
            work.phases.append((name, start, self._env.now))

    def _publish(
        self,
        visit: int,
        entry: _Entry,
        start: float,
        status: str,
        task: Optional[str] = None,
        instance: Any = None,
        phases: Optional[List[Tuple[str, float, float]]] = None,
    ) -> None:
        env = self._env

        def moment(at: float) -> str:
            return env._get_iso_timestamp(env.start_datetime, at)

        env._append_record(
            {
                "stream_type": "visit",
                "sim_ts": float(env.now),
                "timestamp": moment(env.now),
                "key": entry.key,
                "task": task,
                "instance": instance,
                "value": {
                    "arrival": entry.arrival,
                    "visit": visit,
                    "status": status,
                    "started_at": moment(start),
                    "phases": [
                        (name, moment(begin), moment(end))
                        for name, begin, end in phases or ()
                    ],
                },
            }
        )
