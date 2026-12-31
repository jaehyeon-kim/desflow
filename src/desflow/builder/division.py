"""How one run of a split takes its share of the work.

A model that is split has N runs, each with the whole model. The arrivals of all runs
together are those of one run: every run draws the gaps of all arrivals from the seed of
the job and starts each N-th entity. What a run draws for its own entities comes from a
seed of its own. `Division` says which run this is, and makes the parts that differ from
those of an ordinary run, which uses none of this.
"""

import functools
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Generator,
    Iterator,
    NamedTuple,
    Optional,
    Union,
)

import numpy as np
import simpy

from desflow.builder.arrivals import (
    ArrivalPlan,
    ArrivalRun,
    _Counter,
    _not_left,
    defuse_stopped,
)
from desflow.builder.split_checks import arrival_names, stepped_arrivals
from desflow.core.families import read_place, whole
from desflow.core.replay import Row
from desflow.core.sampler import MIN_DELAY, Sampler
from desflow.models.split import Split
from desflow.utils import checked_seconds
from desflow.values.runtime import RunStopped, ValueRuntime
from desflow.values.split import SplitValues

if TYPE_CHECKING:
    from desflow.builder.runs import Parts, RunState
    from desflow.core.environment import DynamicRealtimeEnvironment

# How many gaps of an arrival are drawn at once, for all runs together: few at first,
# and twice as many each time up to the second number
_FIRST_BLOCK, _LAST_BLOCK = 64, 4096


@dataclass(frozen=True)
class Division:
    """Which run of a split this one is.

    Attributes:
        index: The number of the run, from 0.
        split: How the model is split.
        job_seed: The seed of the job, which is the same in each run.
        run_seed: The seed of what this run draws for its own entities.
    """

    index: int
    split: Split
    job_seed: int
    run_seed: int

    @property
    def runs(self) -> int:
        """How many runs the job has."""
        return self.split.runs

    @property
    def shared_tasks(self) -> FrozenSet[str]:
        """The tasks whose rows every run sees."""
        named = [name.split(".", 1) for name in self.split.share]
        return frozenset(name for kind, name in named if kind == "tasks")

    def values(self, *args: Any, **kwargs: Any) -> SplitValues:
        """The values of this run, in place of `ValueRuntime`.

        Args:
            *args: As for `ValueRuntime`.
            **kwargs: As for `ValueRuntime`.
        """
        return SplitValues(
            *args,
            index=self.index,
            runs=self.runs,
            job_seed=self.job_seed,
            shared=self.shared_tasks,
            **kwargs,
        )

    def arrival_run(
        self, parts: "Parts", sim_id: str, common: "Common"
    ) -> Callable[..., "SplitArrivalRun"]:
        """What makes the arrivals of this run, in place of `ArrivalRun`.

        Args:
            parts: The parts of the model.
            sim_id: The model's `sim_id`.
            common: What is the same in each run.
        """
        return functools.partial(
            SplitArrivalRun,
            division=self,
            common=common,
            stepped=frozenset(stepped_arrivals(self.split, parts, sim_id)),
        )

    def name_readings(self, env: "DynamicRealtimeEnvironment", sim_id: str) -> None:
        """Puts the number of the run into the name of each reading, such as
        `Shop.runs.2.stats.tasks.pack.count`, because each run publishes readings of the
        same names. A record that says what a fault's rate is comes from the first run.

        Args:
            env: The run's environment.
            sim_id: The model's `sim_id`.
        """
        publish, label = env.publish_telemetry, env.publish_label

        def publish_telemetry(path_id: str, value: Any) -> None:
            publish(self.reading(path_id), value)

        def publish_label(record: Any, path: Any = None, *args: Any, **kwargs: Any):
            if self.index and str(path).startswith(f"{sim_id}.faults."):
                return
            label(record, path, *args, **kwargs)

        env.publish_telemetry = publish_telemetry  # type: ignore[method-assign]
        env.publish_label = publish_label  # type: ignore[method-assign, assignment]

    def reading(self, path_id: str) -> str:
        """The name of a reading with the number of the run, from 1.

        Args:
            path_id: The name, such as `Shop.stats.tasks.pack.count`.
        """
        first, _, rest = path_id.partition(".")
        return f"{first}.runs.{self.index + 1}.{rest}"

    def number_instances(self, run: "RunState") -> None:
        """Has the instances of each task numbered so that no two runs give a number.

        Args:
            run: The state of the run.
        """
        run.first_instance, run.instance_step = self.index, self.runs


class Common(NamedTuple):
    """What the scenario and the incidents of a run work with. In a split it is the same
    in each run, so a change that they make happens in all runs alike.

    Attributes:
        env: The environment. In a split the first run alone publishes the ground truth.
        sampler: The sampler, which in a split has the seed of the job.
        values: The values, which in a split have the seed of the job.
    """

    env: Any
    sampler: Sampler
    values: ValueRuntime

    def evaluate(self, value: Any) -> Any:
        """Evaluates a value outside a task, such as a scenario step's: it reads the
        registry and the clock, and no entity.

        Args:
            value: The value.
        """
        return self.values.evaluate(value, self.values.scope_of())


class QuietEnvironment:
    """The environment of a run for a process that every run has, such as the scenario.
    It is the environment itself in everything but the ground truth, which the first run
    publishes for all."""

    def __init__(self, env: Any):
        object.__setattr__(self, "_env", env)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._env, name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._env, name, value)

    def publish_label(self, *args: Any, **kwargs: Any) -> None:
        """Publishes nothing."""


def common_of(
    division: Optional[Division],
    env: "DynamicRealtimeEnvironment",
    sampler: Sampler,
    values: ValueRuntime,
) -> Common:
    """What the scenario and the incidents of a run work with.

    Args:
        division: Which run of a split this is, or None.
        env: The run's environment.
        sampler: The run's sampler.
        values: The run's values.
    """
    if division is None:
        return Common(env, sampler, values)
    job = Sampler(seed=division.job_seed)
    shared = ValueRuntime(
        division.job_seed,
        env,
        job,
        values.context,
        live_scope=values._live,
        stop=values._stop,
    )
    shared._kept = values._kept  # the same rows, and not a copy
    return Common(QuietEnvironment(env) if division.index else env, job, shared)


class _StepCounter(_Counter):
    """The numbers of an arrival's entities in one run of a split: every N-th, so no two
    runs give the same."""

    __slots__ = ("step",)

    def __init__(self, first: int, step: int):
        super().__init__()
        self.last = first - step
        self.step = step  # type: ignore[misc]

    def take(self) -> int:
        """See `_Counter.take`."""
        self.last += self.step
        self.holder = None
        return self.last

    def give_back(self, entity: Any) -> None:
        """See `_Counter.give_back`.

        Args:
            entity: The dropped entity.
        """
        if self.holder is entity:
            self.last -= self.step
            self.holder = None


@dataclass
class _Share:
    """Which entities of one divided arrival a run starts.

    Attributes:
        place: The first entity it starts, from 0.
        passed: How many entities of the job came before the first one that a gap
            starts: those the run began with, and the rows of a replay.
        first_at: The time of the first arrival of the job, when the model gives it.
        at: The time of the last arrival of the job that was drawn, or None before the
            first.
        ahead: The times of the run's next arrivals that are drawn already.
        until_own: How many arrivals of the others come before the run's next one.
        block: How many gaps are drawn next.
        seen: How many arrivals of the job there were, for one that a run follows one by
            one.
    """

    place: int
    passed: int = 0
    first_at: Optional[float] = None
    at: Optional[float] = None
    ahead: Iterator[float] = field(default_factory=lambda: iter(()))
    until_own: int = 0
    block: int = _FIRST_BLOCK
    seen: int = 0


@dataclass
class SplitArrivalRun(ArrivalRun):
    """The arrivals of one run of a split.

    An arrival that starts one entity after each gap is drawn whole by every run, from
    the seed of the job, and a run starts every N-th entity. Of an arrival with `count`,
    `keys` or a replay a run starts every N-th entity, key or row. An arrival in `own`
    starts in every run as in an ordinary one.

    Attributes:
        division: Which run this is.
        common: What is the same in each run.
        stepped: The divided arrivals that the run follows one by one, because their pace
            or their state changes while they go on.
        shares: Which entities of each divided arrival the run starts.
    """

    division: Division = None  # type: ignore[assignment]
    common: Common = None  # type: ignore[assignment]
    stepped: FrozenSet[str] = frozenset()
    shares: Dict[str, _Share] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # The first entities of the arrivals go to different runs, so a model of many
        # arrivals with few entities each is divided evenly too
        names = arrival_names(self.arrivals)
        for position, name in enumerate(names):
            if not self.division.split.owns(f"arrivals.{name}"):
                place = (self.division.index - position) % self.division.runs
                share = self.shares[name] = _Share(place)
                if name not in self.stepped:
                    share.first_at = self.first_due.pop(name, None)

    # ------------------------------------------------- numbers and rows

    def _new_counter(self, arrival: str) -> _Counter:
        share = self.shares.get(arrival)
        first = self.division.index if share is None else share.place
        return _StepCounter(first + 1, self.division.runs)

    def replay_sampler(self, arrival: str) -> Sampler:
        """See `ArrivalRun.replay_sampler`. Each run leaves the same rows out.

        Args:
            arrival: The arrival's name.
        """
        return self.common.sampler if arrival in self.shares else self.sampler

    def own_rows(self, arrival: str, rows: Iterator[Row]) -> Iterator[Row]:
        """See `ArrivalRun.own_rows`: every N-th row.

        Args:
            arrival: The arrival's name.
            rows: The rows of the replay.
        """
        share = self.shares.get(arrival)
        if share is None or (
            arrival in self.stepped and arrival in self.arrivals.spawns
        ):
            return rows  # `_followed` passes over the rows of the others
        return self._own_rows(share, rows)

    def _own_rows(self, share: _Share, rows: Iterator[Row]) -> Iterator[Row]:
        for row in rows:
            own = share.passed % self.division.runs == share.place
            share.passed += 1
            if own:
                yield row

    # ------------------------------------------------- gaps

    def _gap(self, arrival: str) -> Union[int, float]:
        """The time to the run's next entity of the arrival, which passes over those of
        the other runs."""
        share = self.shares.get(arrival)
        plan = self.arrivals.plans.get(arrival)
        if share is None or (plan is not None and plan.has_entities):
            return super()._gap(arrival)
        if arrival in self.stepped:
            return self._job_gap(arrival)
        return self._own_gap(arrival, share, self._config(arrival))

    def _config(self, arrival: str) -> Any:
        """The distribution of an arrival's gaps, or None when its gap is a number."""
        plan = self.arrivals.plans.get(arrival)
        if plan is not None and plan.gap is not None:
            return None
        return self.env.registry.get_config(f"{self.sim_id}.arrival.{arrival}")

    def _job_gap(self, arrival: str) -> Union[int, float]:
        """The time between two arrivals of the job."""
        plan = self.arrivals.plans.get(arrival)
        if plan is None or plan.gap is None:
            return self.common.sampler.sample(self._config(arrival))
        gap = read_place(self.common.values, plan.gap)
        return checked_seconds(gap, f"arrival '{arrival}' gap")

    def _own_gap(self, arrival: str, share: _Share, config: Any) -> float:
        """The time to the run's next entity of an arrival whose pace does not change.
        The times are added up from the first arrival on, so they are those of one run."""
        due = next(share.ahead, None)
        while due is None:
            share.ahead = self._times_ahead(arrival, share, config)
            due = next(share.ahead, None)
        return max(due - self.env.now, 0.0)

    def _times_ahead(self, arrival: str, share: _Share, config: Any) -> Iterator[float]:
        """The times of the run's next entities, from a block of gaps of the job."""
        times = []
        if share.at is None:
            now: float = self.env.now
            # After a replay the first gap starts at the last row, kept or not
            share.at = max(self.replay_last.pop(arrival, now), now)
            share.until_own = (share.place - share.passed) % self.division.runs
            if share.first_at is not None:
                share.at = max(share.first_at, now)
                if share.until_own == 0:
                    times.append(float(share.at))
                    share.until_own = self.division.runs
                share.until_own -= 1
        size = share.block
        share.block = min(2 * size, _LAST_BLOCK)
        drawn = np.empty(size + 1)
        drawn[0] = share.at
        drawn[1:] = self._draw(arrival, config, size)
        # Each sum is rounded as the clock of one run is
        sums = np.cumsum(drawn)[1:]
        times += sums[share.until_own :: self.division.runs].tolist()
        share.at = float(sums[-1])
        share.until_own = (share.until_own - size) % self.division.runs
        return iter(times)

    def _draw(self, arrival: str, config: Any, size: int) -> Any:
        """Gaps of the job, the same as `size` calls of `sample` give."""
        if config is None:
            return self.arrivals.plans[arrival].gap  # one number for all
        sampler = self.common.sampler
        generator = sampler.generator(config.stream) if config.stream else None
        if (
            generator is not None
            and config.dist == "exponential"
            and config.factor == 1
        ):
            return np.maximum(generator.exponential(1.0 / config.rate, size), MIN_DELAY)
        return [sampler.sample(config) for _ in range(size)]

    def _sample_of(self, arrival: str) -> Callable[[Any], Union[int, float]]:
        """See `ArrivalRun._sample_of`."""
        share = self.shares.get(arrival)
        if share is None:
            return super()._sample_of(arrival)
        return functools.partial(self._own_gap, arrival, share)

    # ------------------------------------------------- arrivals followed one by one

    def _follows(self, arrival: str) -> bool:
        """Whether the run follows an arrival one by one now: a replay is divided by its
        rows until the last one has started."""
        if arrival not in self.stepped or arrival in self.arrivals.streams:
            return False
        return arrival not in self.arrivals.replays or arrival in self.replays_done

    def _key_planner(self, arrival: str) -> Optional[Callable[[], simpy.Event]]:
        return None if arrival in self.stepped else super()._key_planner(arrival)

    def _entity_loop(
        self, arrival: str, task: str
    ) -> Optional[Generator[Any, Any, None]]:
        return None if arrival in self.stepped else super()._entity_loop(arrival, task)

    def wait_for_arrival(self, arrival_id: str) -> simpy.Event:
        """See `ArrivalRun.wait_for_arrival`.

        Args:
            arrival_id: The arrival's name.
        """
        if arrival_id not in self.stepped:
            return super().wait_for_arrival(arrival_id)
        if arrival_id in self.arrivals.replays:
            row = self._next_replayed(arrival_id)
            if row is not None:
                return row
        process = self.env.process(self._next_own(arrival_id))
        process.callbacks.append(defuse_stopped)
        return process

    def _next_own(self, arrival: str) -> Generator[Any, Any, Any]:
        """Waits for the run's next entity, and passes over those of the others."""
        share = self.shares[arrival]
        while not self._is_own(share):
            yield self.env.timeout(self._job_delay(arrival))
            share.seen += 1
        entity = yield self._own_due(arrival)
        share.seen += 1
        return entity

    def _is_own(self, share: _Share) -> bool:
        """Whether the next arrival of the job is one of this run."""
        return (share.passed + share.seen) % self.division.runs == share.place

    def _job_delay(self, arrival: str) -> Union[int, float]:
        """The time to the next arrival of the job, from now."""
        now: float = self.env.now
        first = self.first_due.pop(arrival, None)
        if first is not None:
            return max(first - now, 0)
        return self._job_gap(arrival) + max(self.replay_last.pop(arrival, now) - now, 0)

    def _own_due(self, arrival: str) -> simpy.Event:
        """The wait for the next arrival of the job, which starts an entity here."""
        options = self.arrivals.entities.get(arrival)
        entity = self.new_entity(arrival, options, generate=False)
        event = self.env.timeout(self._job_delay(arrival), value=entity)
        self._generate_when_due(event, entity, options)
        return event

    def loop(self, arrival: str, task: str) -> Generator[Any, Any, None]:
        """See `ArrivalRun.loop`.

        Args:
            arrival: The arrival's name.
            task: The task each entity starts.

        Yields:
            Any: The events the loop waits for.
        """
        if arrival not in self.stepped:
            yield from super().loop(arrival, task)
            return
        plan = self.arrivals.plans.get(arrival) or ArrivalPlan()
        if not plan.sourceless:
            yield from self._followed(arrival, task, plan)

    def _followed(
        self, arrival: str, task: str, plan: ArrivalPlan
    ) -> Generator[Any, Any, None]:
        """`source` for an arrival that the run follows one by one. An arrival that falls
        while the source is off belongs to nobody, so the runs count only the others."""
        share = self.shares[arrival]
        limit, begun = self._limit(arrival, plan, whole_job=True), 0
        restart = plan.off_mode == "restart"
        while limit is None or begun < limit:
            if restart:
                while not self.on.get(arrival, True):
                    yield self._change(arrival)
            own = self._is_own(share)
            due = self._row_due(arrival, own)
            from_row = due is not None
            if due is None:
                due = (
                    self._own_due(arrival)
                    if own
                    else self.env.timeout(self._job_delay(arrival))
                )
            if restart:
                yield self._due_or_change(arrival, due)
                if not due.processed:
                    # The source went off first: this arrival is dropped
                    if own:
                        self._drop(arrival, due._value, pending=due)
                    continue
                entity = due.value
            else:
                entity = yield due
            if not self.on.get(arrival, True):
                if own:
                    self._drop(arrival, entity)
                continue
            begun += 1
            if from_row:
                share.passed += 1
            else:
                share.seen += 1
            if own:
                for member in self._members(arrival, plan, entity):
                    if self._admit(arrival, member, _not_left(member)):
                        self.start_task(task, member, None)

    def _row_due(self, arrival: str, own: bool) -> Optional[simpy.Event]:
        """The wait for the next row of the job's replay, or None after the last one of a
        replay that goes on with its distribution, and for an arrival without one."""
        if arrival not in self.arrivals.replays:
            return None
        if not own:
            row = next(self.replay_rows[arrival], None)
            if row is not None:
                return self.env.timeout(max(row.time - self.env.now, 0))
        return self._next_replayed(arrival)

    # ------------------------------------------------- counts

    def _limit(
        self, arrival: str, plan: ArrivalPlan, whole_job: bool = False
    ) -> Optional[int]:
        """How many entities the run starts of the `max_events` of the job. The limit of
        an arrival with several entities is for each of them."""
        limit = super()._limit(arrival, plan)
        share = self.shares.get(arrival)
        if limit is None or share is None or plan.has_entities or whole_job:
            return limit
        first = (share.place - share.passed) % self.division.runs
        return len(range(first, limit, self.division.runs))

    def start_initial(self, arrival: str, plan: ArrivalPlan) -> None:
        """See `ArrivalRun.start_initial`: every N-th of the entities.

        Args:
            arrival: The arrival's name.
            plan: The arrival's plan.
        """
        share = self.shares.get(arrival)
        if share is None:
            super().start_initial(arrival, plan)
            return
        task, options = (
            self.arrivals.spawns[arrival],
            self.arrivals.entities.get(arrival),
        )
        for _ in range(share.place, plan.initial, self.division.runs):
            entity = self.new_entity(arrival, options, generate=False)
            try:
                self._make_entity(entity)
            except RunStopped:
                return  # a `row` with on_end: stop ended the run before it began
            self.start_task(task, entity, None)
        share.passed += plan.initial

    def start_entities(
        self, arrival: str, task: str, plan: ArrivalPlan
    ) -> Generator[Any, Any, None]:
        """See `ArrivalRun.start_entities`: every N-th entity starts here, at the time it
        has in one run.

        Args:
            arrival: The arrival's name.
            task: The task each entity starts.
            plan: The arrival's settings.

        Yields:
            Any: The events the loop waits for.
        """
        share = self.shares.get(arrival)
        if share is None:
            yield from super().start_entities(arrival, task, plan)
            return
        if plan.keys is not None:
            number = len(plan.keys)
        else:
            number = max(whole(self.value(plan.count), f"arrival '{arrival}' count"), 0)
        for index in range(number):
            if index % self.division.runs == share.place:
                process = self.env.process(self.entity_loop(arrival, task, plan, index))
                process.callbacks.append(defuse_stopped)
                self.processes.append(process)
            if index < number - 1:
                apart = read_place(self.common.values, plan.stagger)
                apart = checked_seconds(apart, f"arrival '{arrival}' stagger")
                if apart > 0:
                    yield self.env.timeout(apart)
