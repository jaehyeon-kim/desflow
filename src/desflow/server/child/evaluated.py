"""A run that stands still between the calls of an AI agent, for an evaluation."""

from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, Mapping, Optional

from desflow.builder.context import SimulationContext, parts_of
from desflow.core.environment import in_zone, resolve_zone
from desflow.core.statistics import published_value
from desflow.server.child import protocol

# What every evaluation counts its dates from, so its records hold no real time
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
# How many of the last events, and of the points of a reading, an agent can see
KEPT_EVENTS = 200
KEPT_POINTS = 60


class Evaluated:
    """The part of a run that the server's evaluation needs: the planted fault, the
    steps of the clock, and what the agent may see.

    An observation holds no run id, no label, no parameter and no real time, so the same
    seed and the same calls give the same one.

    Args:
        context: The context of the run, before its start.
        spec: The `steps` that plant the fault.
    """

    def __init__(self, context: SimulationContext, spec: Mapping[str, Any]):
        self._context = context
        self._events: Deque[Dict[str, Any]] = deque(maxlen=KEPT_EVENTS)
        parts = parts_of(context)
        self._history = protocol.History(parts.sinks.stats_interval)
        # It writes to nobody, and nothing but the agent changes it
        parts.sinks.egress.clear()
        context.factor = 0
        context.strict = False
        context.go_live_at = None
        if context.logical_start_time is None:
            zone = resolve_zone(context.timezone)
            context.logical_start_time = in_zone(START, zone)
        defaults = parts.defaults
        defaults.drain = defaults.segments = None
        defaults.steps = False
        if spec["steps"]:
            context.add_scenario(spec["steps"])

    def take(self, record: Mapping[str, Any]) -> None:
        """Keeps a record for the agent, unless it says what is true in the model.

        Args:
            record: The record.
        """
        kind = record["stream_type"]
        if kind == "telemetry":
            if not record["path_id"].startswith("system."):
                self._history.add(record["path_id"], record["sim_ts"], record["value"])
        elif kind == "event":
            self._events.append(
                {key: value for key, value in record.items() if key != "stream_type"}
            )

    @property
    def ended(self) -> bool:
        """Whether the run has reached its end, by its `until` or its own stop."""
        run = parts_of(self._context).run
        return bool(run.stopped or run.end_done or self._context.env.now >= run.until)

    def advance(self, seconds: Optional[float] = None) -> None:
        """Runs the simulation on, at most to its end.

        Args:
            seconds: How long, or None for the end.
        """
        if self.ended:
            return
        end = parts_of(self._context).run.until
        now = self._context.env.now
        target = end if seconds is None else min(now + seconds, end)
        if target > now:  # a time that is too small does not move the clock
            self._context.advance(target)

    def observation(self) -> Dict[str, Any]:
        """What the agent sees now."""
        env = self._context.env
        prefix = f"{self._context.sim_id}.stats."
        return {
            "sim_ts": env.now,
            "start": self._context.initial_time,
            "until": parts_of(self._context).run.until,
            "ended": self.ended,
            "readings": {
                path.removeprefix(prefix): value
                for path, value in env.stats.readings().items()
            },
            "series": {
                path.removeprefix(prefix): protocol.thinned(series.points, KEPT_POINTS)
                for path, series in self._history.series.items()
            },
            "events": list(self._events),
        }

    def measure(self, name: str) -> Optional[float]:
        """Runs to the end, and gives a measure of what is left of the run, or None when
        nothing is left or there is no such reading.

        Args:
            name: The measure, such as `tasks.pack.wait_mean`.
        """
        if self.ended:
            return None
        env = self._context.env
        env.stats.reset()
        self.advance()
        prefix = f"{self._context.sim_id}.stats."
        value = published_value(env.stats.readings(), prefix + name, prefix=prefix)
        return None if value is None else float(value)
