"""When a discovered model starts and ends, and the steps that open and close it."""

import math
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Dict, FrozenSet, List, Mapping, Optional, Tuple

from desflow.builder.daily import DAYS
from desflow.mining.numbers import Arrivals, short
from desflow.mining.pools import Pools
from desflow.mining.week import HOUR, HOURS, WEEK, Clocks, moment_at, spans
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


@dataclass(frozen=True)
class Begin:
    """A run that starts in the middle of the work.

    Attributes:
        at: The time, in seconds since 1970.
        serving: How many cases each pool serves then. A pool that has fewer units at
            this hour starts with as many, and has its own number at once.
        on: The workers of each pool who serve a case then.
    """

    at: float
    serving: Mapping[str, int] = field(default_factory=dict)
    on: Mapping[str, FrozenSet[str]] = field(default_factory=dict)


# The hour of the week of a step, its place among the steps of one time, and the step
Step = Tuple[int, int, Dict[str, Any]]


class Timetable:
    """The start and the length of a run, and its scenario.

    A run with opening hours starts on a Monday and lasts for whole weeks. Its steps are
    at a time of day, so its pools go on to open and close while the last cases leave.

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
        begin: When the run starts, for one that does not start with the log.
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
        begin: Optional[Begin] = None,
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
            first = moment_at(arrivals.first, monday.tzinfo)
            self._start = first.replace(minute=0, second=0, microsecond=0)
            # Longer than the log, so that its last case arrives before the end
            if replay is not None:
                span = arrivals.last - self._start.timestamp()
            self._length = max(math.floor(span / HOUR) + 1, math.ceil(least / HOUR))
        self._begin = begin
        # The steps are on the hour, and such a run can start between two
        self._late = timedelta(0)
        if begin is not None:
            moment = moment_at(begin.at, monday.tzinfo)
            self._start = moment.replace(minute=0, second=0, microsecond=0)
            self._late = moment - self._start

    def simulation(self) -> Dict[str, Any]:
        """The start time of the run and its zone, for the `simulation` section."""
        start = (self._start + self._late).replace(tzinfo=None)
        found = {"logical_start_time": start.isoformat()}
        zone = getattr(self._start.tzinfo, "key", None)
        return found if zone is None else {**found, "timezone": zone}

    def run(self) -> Dict[str, Any]:
        """The `run` section."""
        return {"until": self._moment(self._length), "drain": True}

    def scenario(self) -> List[Dict[str, Any]]:
        """The `scenario` section: the first steps, then those of each day in time
        order."""
        return self._first_steps() + _daily(
            self._capacity_steps() + self._arrival_steps()
        )

    def capacity(self, pool: str) -> int:
        """The units of a pool when the run starts.

        Args:
            pool: The pool's name.
        """
        serving = 0 if self._begin is None else self._begin.serving.get(pool, 0)
        return max(self._pools.pools[pool].capacity[self._hour(0)], serving)

    def on_duty(self, pool: str, worker: Worker) -> bool:
        """Whether a worker is there when the run starts.

        Args:
            pool: The pool's name.
            worker: The worker.
        """
        return self._hour(0) in worker.hours or self._stays(pool, worker)

    def _stays(self, pool: str, worker: Worker) -> bool:
        """Whether a worker who should not be there serves a case when the run starts."""
        serves = self._begin is not None and worker.name in self._begin.on.get(pool, ())
        return serves and self._hour(0) not in worker.hours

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
        """The rate when the run starts. While the arrivals are closed, it is the last
        one before they closed."""
        return self._rate(0) or self._rate_before(self._hour(0))

    def _rate_before(self, hour: int) -> float:
        """The last rate above 0 before an hour of the week, also from the week before."""
        rates = self._arrivals.rates or (1.0,) * HOURS
        before = (rates[(hour - n) % HOURS] for n in range(1, HOURS + 1))
        return next((rate for rate in before if rate), 1.0)

    def _moment(self, hour: int) -> str:
        """When the clocks have gone on by this many hours, as a duration."""
        if not self._late:
            return f"{self._after(hour)} hours"
        after = self._after(hour) * HOUR - self._late.total_seconds()
        return f"{max(round(after, 3), 0):.12g} s"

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
            path = f"{self._sim_id}.resources.{name}.current_cap"
            for hour, units in enumerate(pool.capacity):
                if units != pool.capacity[hour - 1]:
                    steps.append((hour, 0, {"path": path, "value": units}))
        return steps

    def _duty_steps(self, pool: str) -> List[Step]:
        steps: List[Step] = []
        for worker in self._workers.pools[pool]:
            path = f"{self._sim_id}.resources.{pool}.units.{worker.name}.on_duty"
            for hour in range(HOURS):
                there = hour in worker.hours
                if there != ((hour - 1) % HOURS in worker.hours):
                    steps.append((hour, 0, {"path": path, "value": there}))
        return steps

    def _arrival_steps(self) -> List[Step]:
        """A new rate begins with a new gap: the old one is dropped, which changes
        nothing for exponential gaps."""
        steps: List[Step] = []
        rates = self._arrivals.rates
        if rates is None:
            return steps
        path = f"{self._sim_id}.arrival.{self._name}.rate"
        for hour, rate in enumerate(rates):
            before = rates[hour - 1]
            if rate == before:
                continue
            if rate and rate != self._rate_before(hour):
                steps.append((hour, 1, {"path": path, "value": short(rate / HOUR)}))
            if before:
                steps.append((hour, 2, {"deactivate": self._name}))
            if rate:
                steps.append((hour, 3, {"activate": self._name}))
        return steps

    def _first_steps(self) -> List[Dict[str, Any]]:
        """The steps at the start of a run in which a pool serves more cases than it
        should have units then."""
        found: List[Dict[str, Any]] = []
        for name, pool in self._pools.pools.items():
            path = f"{self._sim_id}.resources.{name}"
            if name in self._workers.pools:
                found += [
                    {"path": f"{path}.units.{worker.name}.on_duty", "value": False}
                    for worker in self._workers.pools[name]
                    if self._stays(name, worker)
                ]
            elif self.capacity(name) != (own := pool.capacity[self._hour(0)]):
                found.append({"path": f"{path}.current_cap", "value": own})
        return [{"at": 0, **step} for step in found]


def _daily(steps: List[Step]) -> List[Dict[str, Any]]:
    """The steps of a week as daily steps: one for each time of day and change, with the
    days on which it is made."""
    days_of: Dict[Tuple[int, int, str], List[int]] = {}
    changes: Dict[str, Dict[str, Any]] = {}
    for hour, place, step in steps:
        changes.setdefault(repr(step), step)
        days_of.setdefault((hour % 24, place, repr(step)), []).append(hour // 24)
    order = list(changes)
    found = []
    for (clock, _, change), days in sorted(
        days_of.items(), key=lambda each: (*each[0][:2], order.index(each[0][2]))
    ):
        for first, last in spans(days):
            when: Dict[str, Any] = {"daily": f"{clock:02d}:00"}
            if last - first < 6:
                when["days"] = DAYS[first] + (f"-{DAYS[last]}" if last > first else "")
            found.append({**when, **changes[change]})
    return found
