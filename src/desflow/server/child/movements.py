"""The way of each entity through the tasks of a run, which the server's page plays once
the run has ended."""

import math
from typing import Any, Dict, List, Mapping, Optional

# The most tasks that entities went through, and the most changes of resources, stores and
# containers. The record ends where the first of the two is reached
MOST_STEPS = 10_000
MOST_LEVELS = 50_000


class Movements:
    """Collects what `core.observer.RunObserver` gives, up to a limit.

    Attributes:
        start: The simulation time the record starts at, set once the run has started.
        end: The simulation time up to which it is complete.
        complete: Whether it holds the whole run.
    """

    def __init__(self) -> None:
        self.start = 0.0
        self.end = 0.0
        self.complete = True
        self._entities: Dict[int, Dict[str, Any]] = {}
        self._steps = 0
        self._levels: Dict[str, Dict[str, List[List[Any]]]] = {}
        self._changes = 0

    def on_visit(self, visit: Mapping[str, Any]) -> bool:
        """Takes an entity that has left or a task that has ended. Returns False when
        there is no room for more.

        Args:
            visit: The visit, as `core.visits.ObservedVisits` gives it.
        """
        entity = self._entities.setdefault(
            visit["visit"],
            {
                "key": visit["key"],
                "arrival": visit["arrival"],
                "start": visit["start"],
                "end": None,
                "status": "unfinished",
                "steps": [],
            },
        )
        if visit["task"] is None:
            entity.update({k: visit[k] for k in ("start", "end", "status")})
        else:
            self._steps += 1
            entity["steps"].append(
                {
                    **{k: visit[k] for k in ("task", "start", "end", "status")},
                    "phases": visit["phases"],
                }
            )
        self.end = max(self.end, visit["end"])
        if self._steps < MOST_STEPS and self._changes < MOST_LEVELS:
            return True
        self.complete = False
        return False

    def on_level(
        self, category: str, name: str, at: float, readings: Mapping[str, Any]
    ) -> None:
        """Takes the new readings of a resource, store or container.

        Args:
            category: `resources`, `stores` or `containers`.
            name: Its name.
            at: The simulation time.
            readings: Its readings.
        """
        units = readings["capacity"]
        row: List[Any] = [
            readings["in_use" if category == "resources" else "level"],
            None if math.isinf(units) else units,
        ]
        if category == "resources":
            row.append(readings["queue_length"])
        rows = self._levels.setdefault(category, {}).setdefault(name, [])
        if rows and rows[-1][1:] == row:
            return
        # Of the changes at one time, and of those in the warm-up, the last is enough
        if rows and (rows[-1][0] == at or at < self.start):
            rows[-1] = [at, *row]
            return
        if self._changes < MOST_LEVELS:
            self._changes += 1
            rows.append([at, *row])

    def document(self, now: Optional[float]) -> Dict[str, Any]:
        """The record as the server stores it and its API gives it.

        Args:
            now: The simulation time at which the run ended.
        """
        entities = sorted(self._entities.values(), key=lambda one: one["start"])
        for one in entities:
            one["steps"].sort(key=lambda step: step["start"])
        return {
            "start": self.start,
            "end": now if self.complete and now is not None else self.end,
            "complete": self.complete,
            "entities": entities,
            **{
                category: self._levels.get(category, {})
                for category in ("resources", "stores", "containers")
            },
        }
