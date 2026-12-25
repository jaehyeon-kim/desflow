"""When a discovered model starts and ends, and the steps that open and close it."""

import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from desflow.mining.numbers import Arrivals, short
from desflow.mining.pools import Pools
from desflow.mining.week import HOUR, HOURS, WEEK, Clocks
from desflow.mining.workers import Worker, Workers

_MOST_WEEKS = 4


@dataclass(frozen=True)
class Replay:
    """Arrivals that are not drawn, to compare a model with a part of a log.

    Attributes:
        path: A CSV file with their times, in ISO form, in the column `time`.
        first: The first one, in seconds since 1970.
        last: The last one.
        count: How many there are.
    """

    path: str
    first: float
    last: float
    count: int


# The time of a step in hours on the clocks, its place among the steps of one time, and the step
Step = Tuple[int, int, Dict[str, Any]]


class Timetable:
    """The start and the length of a run, and its scenario.

    A run with opening hours starts on a Monday and lasts for whole weeks. Its arrivals
    then stop, and its pools open and close for one more week, because a step after
    `run.until` never applies and the last cases still wait for a pool to open.

    Args:
        arrivals: The arrivals of the log.
        pools: Its pools.
        clocks: Its clocks.
        sim_id: The `sim_id` of the blueprint.
        arrival: The name of its arrival.
        replay: The arrivals to use in the place of drawn ones. The run is then as long
            as they need.
        least: The seconds that cases must arrive for, when the run is a trial.
        workers: The pools whose workers have names, with the hours of each.
    """

    def __init__(
        self,
        arrivals: Arrivals,
        pools: Pools,
        clocks: Clocks,
        sim_id: str,
        arrival: str,
        replay: Optional[Replay] = None,
        least: float = 0.0,
        workers: Workers = Workers(),
    ):
        if replay is not None:
            arrivals = Arrivals(None, None, replay.first, replay.last, replay.count)
        self._replay = replay
        self._arrivals = arrivals
        self._pools = pools
        self._workers = workers
        self._sim_id = sim_id
        self._name = arrival
        span = arrivals.last - arrivals.first
        # Two shifts can keep the same number of workers there at all hours
        self.hourly = (
            arrivals.rates is not None
            or any(len(set(pool.capacity)) > 1 for pool in pools.pools.values())
            or any(
                len(each.hours) < HOURS
                for group in workers.pools.values()
                for each in group
            )
        )
        monday = clocks.monday(arrivals.first)
        self._weekly = self.hourly or span >= WEEK
        if self._weekly:
            self._start = monday
            weeks = min(max(math.ceil(span / WEEK), 1), _MOST_WEEKS)
            weeks = max(weeks, math.ceil(least / WEEK))
            if replay is not None:
                weeks = int((arrivals.last - monday.timestamp()) // WEEK) + 1
            self._length = weeks * HOURS
        else:
            first = datetime.fromtimestamp(arrivals.first, monday.tzinfo)
            self._start = first.replace(minute=0, second=0, microsecond=0)
            # Longer than the log, so that its last case arrives before the end
            if replay is not None:
                span = arrivals.last - self._start.timestamp()
            self._length = max(math.floor(span / HOUR) + 1, math.ceil(least / HOUR))

    def simulation(self) -> Dict[str, Any]:
        """The start time of the run and its zone, for the `simulation` section."""
        found = {"logical_start_time": self._start.replace(tzinfo=None).isoformat()}
        zone = getattr(self._start.tzinfo, "key", None)
        return found if zone is None else {**found, "timezone": zone}

    def run(self) -> Dict[str, Any]:
        """The `run` section."""
        until = self._length + (HOURS if self.hourly else 0)
        return {"until": f"{self._after(until)} hours", "drain": True}

    def scenario(self) -> List[Dict[str, Any]]:
        """The `scenario` section, in time order."""
        steps = self._capacity_steps() + self._arrival_steps()
        drawn = self._replay is None
        if drawn and self.hourly and self._rate(self._length - 1) > 0:
            steps.append((self._length, 2, {"deactivate": self._name}))
        return [
            {"at": f"{self._after(hour)} hours", **step}
            for hour, _, step in sorted(steps, key=lambda each: each[:2])
        ]

    def capacity(self, pool: str) -> int:
        """The units of a pool when the run starts.

        Args:
            pool: The pool's name.
        """
        return self._pools.pools[pool].capacity[self._hour(0)]

    def on_duty(self, worker: Worker) -> bool:
        """Whether a worker is there when the run starts.

        Args:
            worker: The worker.
        """
        return self._hour(0) in worker.hours

    def arrival(self) -> Dict[str, Any]:
        """The distribution of the arrival, and whether it starts closed."""
        if self._replay is not None:
            times = {"path": self._replay.path, "time": "time", "unit": "timestamp"}
            return {"replay": {**times, "fields": []}}
        found: Dict[str, Any]
        if self._arrivals.rates is not None:
            found = {"dist": "exponential", "mean": short(HOUR / self._first_rate())}
            if self._rate(0) == 0:
                found["active"] = False
        elif self._arrivals.times is not None:
            found = dict(self._arrivals.times.settings)
        else:
            found = {"dist": "constant", "value": 1, "max_events": self._arrivals.count}
        if self.hourly:
            found["off_mode"] = "restart"
        return found

    def _first_rate(self) -> float:
        return self._rate(0) or max(self._arrivals.rates or (1.0,))

    def _after(self, hour: int) -> float:
        """The hours that pass until the clocks have gone on by this many. They differ
        by one after daylight saving time begins or ends."""
        if not self._weekly:
            return hour
        there = self._start + timedelta(hours=hour)
        return short((there.timestamp() - self._start.timestamp()) / HOUR)

    def _hour(self, hour: int) -> int:
        """The hour of the week, some hours after the start of the run on its clocks."""
        return (self._start.weekday() * 24 + self._start.hour + hour) % HOURS

    def _rate(self, hour: int) -> float:
        rates = self._arrivals.rates
        return 1.0 if rates is None else rates[self._hour(hour)]

    def _capacity_steps(self) -> List[Step]:
        steps: List[Step] = []
        for name, pool in self._pools.pools.items():
            if name in self._workers.pools:
                steps += self._duty_steps(name)
                continue
            capacity = pool.capacity
            path = f"{self._sim_id}.resources.{name}.current_cap"
            for hour in range(1, self._length + HOURS):
                units = capacity[self._hour(hour)]
                if units != capacity[self._hour(hour - 1)]:
                    steps.append((hour, 0, {"path": path, "value": units}))
        return steps

    def _duty_steps(self, pool: str) -> List[Step]:
        steps: List[Step] = []
        for worker in self._workers.pools[pool]:
            path = f"{self._sim_id}.resources.{pool}.units.{worker.name}.on_duty"
            for hour in range(1, self._length + HOURS):
                there = self._hour(hour) in worker.hours
                if there != (self._hour(hour - 1) in worker.hours):
                    steps.append((hour, 0, {"path": path, "value": there}))
        return steps

    def _arrival_steps(self) -> List[Step]:
        """A new rate begins with a new gap: the old one is dropped, which changes
        nothing for exponential gaps."""
        steps: List[Step] = []
        if self._arrivals.rates is None:
            return steps
        path = f"{self._sim_id}.arrival.{self._name}.rate"
        set_to = self._first_rate()
        for hour in range(1, self._length):
            rate, before = self._rate(hour), self._rate(hour - 1)
            if rate == before:
                continue
            if rate and rate != set_to:
                steps.append((hour, 1, {"path": path, "value": short(rate / HOUR)}))
                set_to = rate
            if before:
                steps.append((hour, 2, {"deactivate": self._name}))
            if rate:
                steps.append((hour, 3, {"activate": self._name}))
        return steps
