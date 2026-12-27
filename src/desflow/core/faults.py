"""Applies the delivery faults of one sink to the records on their way to it."""

import functools
import logging
import math
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple, Union

import numpy as np

from desflow.core.expressions import Expression, Scope
from desflow.core.sampler import stream_key
from desflow.models.faults import Faults

logger = logging.getLogger(__name__)

# The counter of each fault
COUNTERS = {
    "drop": "dropped",
    "repeat": "repeated",
    "delay": "delayed",
    "null_field": "nulled",
    "shift_time": "shifted",
    "change_value": "changed",
}


def _matcher(
    where: Union[str, Callable[..., Any], None],
) -> Optional[Callable[[Dict[str, Any]], Any]]:
    """What tells whether a record can be faulted, from an expression or a function."""
    if not isinstance(where, str):
        return where
    expression = Expression(where, records=True)

    def matches(record: Dict[str, Any]) -> bool:
        try:
            return bool(expression.evaluate(Scope(record=record)))
        except ValueError as exc:
            raise ValueError(f"egress faults where: {exc}") from None

    return matches


class FaultStage:
    """The faults of one sink in one run. It works in the simulation thread, so the
    same seed gives the same faults.

    Args:
        env: The run's environment.
        faults: The settings.
        rates: Reads each fault's current rate, by the fault's name.
        send: Puts a record into the sink's buffer.
        rng: The stage's own random sequence.
        evaluate: Gives the value of a generator mapping; None when there is none.
    """

    def __init__(
        self,
        env: Any,
        faults: Faults,
        rates: Dict[str, Callable[[], float]],
        send: Callable[[Dict[str, Any]], None],
        rng: np.random.Generator,
        evaluate: Optional[Callable[[Any], Any]] = None,
    ):
        self._env = env
        self._faults = faults
        self._rates = rates
        self._send = send
        self._rng = rng
        self._evaluate = evaluate
        self._streams = frozenset(faults.streams)
        self._where = _matcher(faults.where)
        self._given = dict(faults.given())
        # The held records, by the order they were held in, with their release time
        self._held: Dict[int, Tuple[float, Dict[str, Any]]] = {}
        self._holds = 0
        self._warned = False
        self._report: Callable[[], None] = lambda: None
        self.counts = {COUNTERS[name]: 0 for name in self._given}

    def receive(self, record: Dict[str, Any]) -> None:
        """Sends one record on: as it is, changed, more than once, later or never.

        Args:
            record: The record, which other sinks share, so it is not changed.
        """
        # The lag and the counters of the faults say how the run itself went
        own = str(record.get("path_id", "")).startswith("system.")
        if (
            own
            or record["stream_type"] not in self._streams
            or (self._where is not None and not self._where(record))
        ):
            self._send(record)
            return
        name = self._outcome()
        if name is None:
            self._send(record)
        else:
            getattr(self, f"_{name}")(record, self._given[name])

    def _outcome(self) -> Optional[str]:
        """The fault of the next record, or None. One draw decides, so a changed rate
        moves no later draw."""
        rates = {name: read() for name, read in self._rates.items()}
        total = sum(rates.values())
        if total > 1 + 1e-9 and not self._warned:
            self._warned = True
            logger.warning(
                "The fault rates of a sink add up to %g. Each record gets one outcome, "
                "so they are scaled to add up to 1.",
                total,
            )
        draw = self._rng.random() * max(total, 1.0)
        for name, rate in rates.items():
            if draw < rate:
                return name
            draw -= rate
        return None

    def _count(self, name: str, by: int = 1) -> None:
        self.counts[COUNTERS[name]] += by

    def _drop(self, record: Dict[str, Any], fault: Any) -> None:
        self._count("drop")

    def _repeat(self, record: Dict[str, Any], fault: Any) -> None:
        self._count("repeat", fault.times)
        for _ in range(fault.times + 1):
            self._send(record)

    def _delay(self, record: Dict[str, Any], fault: Any) -> None:
        seconds = self._seconds(fault.seconds)
        if seconds <= 0:
            raise ValueError(f"a delay is longer than 0 seconds, got {seconds:g}")
        self._count("delay")
        self._holds += 1
        number = self._holds
        self._held[number] = (self._env.now + seconds, record)
        release = self._env.internal_timeout(seconds)
        release.callbacks.append(lambda _: self._release(number))

    def _release(self, number: int) -> None:
        held = self._held.pop(number, None)
        if held is not None:
            self._send(held[1])

    def release_all(self) -> None:
        """Sends every record that is still held, in the order of its release time,
        for the end of a run."""
        order = sorted(self._held, key=lambda number: (self._held[number][0], number))
        for number in order:
            self._release(number)

    def finish(self) -> None:
        """Sends what is still held and publishes the last counters, at the end of a
        run."""
        self.release_all()
        self._report()

    def report_with(self, report: Callable[[], None], interval: float) -> None:
        """Publishes the counters now and then, and at the end.

        Args:
            report: Publishes them.
            interval: The simulation seconds between two publications.
        """
        self._report = report
        if math.isfinite(interval):
            self._env.start_internal(self._report_loop(interval))

    def _report_loop(self, interval: float) -> Iterator[Any]:
        while True:
            yield self._env.internal_timeout(interval)
            self._report()

    def _null_field(self, record: Dict[str, Any], fault: Any) -> None:
        value = record.get("value")
        names = (
            [name for name in fault.fields if name in value]
            if isinstance(value, dict)
            else []
        )
        if names:
            self._count("null_field")
            record = {**record, "value": {**value, **dict.fromkeys(names)}}  # type: ignore[dict-item]
        self._send(record)

    def _shift_time(self, record: Dict[str, Any], fault: Any) -> None:
        self._count("shift_time")
        moment = record["sim_ts"] + self._seconds(fault.seconds)
        env = self._env
        timestamp = env._get_iso_timestamp(env.start_datetime, moment)
        self._send({**record, "timestamp": timestamp})

    def _change_value(self, record: Dict[str, Any], fault: Any) -> None:
        self._send(record)
        value = record.get("value")
        if isinstance(value, dict):
            self._count("change_value")
            changed = {name: self._value(given) for name, given in fault.fields.items()}
            self._send({**record, "value": self._env.json_value({**value, **changed})})

    def _value(self, given: Any) -> Any:
        """A setting's value: what a function returns or a generator gives."""
        if callable(given):
            return given(self._rng)
        return given if self._evaluate is None else self._evaluate(given)

    def _seconds(self, given: Any) -> float:
        seconds = self._value(given)
        if (
            isinstance(seconds, bool)
            or not isinstance(seconds, (int, float, np.number))
            or not math.isfinite(seconds)
        ):
            raise ValueError(
                f"the seconds of a fault are a finite number, got {seconds!r}"
            )
        return float(seconds)

    @property
    def held(self) -> List[Dict[str, Any]]:
        """The records that wait for their release."""
        return [record for _, record in self._held.values()]


@dataclass(frozen=True)
class SinkFaults:
    """The delivery faults of one sink, with what a run needs to apply them.

    Attributes:
        name: The sink's name in the paths of its rates and counters.
        faults: The settings, as a mapping or a `Faults`: `drop`, `repeat`, `delay`,
            `null_field`, `shift_time` and `change_value`, each with its `rate` from 0
            to 1, and `where`, `streams` and `report_interval`.
        sim_id: The simulation's id, the first part of the paths of its rates.
        seed: The seed of the faults' random sequence; None draws other faults in
            each run.
        rng: The random sequence itself, in place of `seed`.
        evaluate: Gives the value of a generator; None when no setting has one.
    """

    name: str
    faults: Any
    sim_id: str = "sim"
    seed: Optional[int] = None
    rng: Optional[np.random.Generator] = None
    evaluate: Optional[Callable[[Any], Any]] = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "faults", Faults.model_validate(self.faults))
        # An expression that cannot be read is refused before the run
        _matcher(self.faults.where)

    def rate_path(self, fault: str) -> str:
        """The registry path of a fault's rate.

        Args:
            fault: The fault, such as `drop`.
        """
        return f"{self.sim_id}.faults.{self.name}.{fault}.rate"

    def start(
        self, env: Any, send: Callable[[Dict[str, Any]], None], warmup: float
    ) -> FaultStage:
        """The stage of one run. Its rates are in the registry, and each change of one
        publishes a ground-truth record.

        Args:
            env: The run's environment.
            send: Puts a record into the sink's buffer.
            warmup: The simulation seconds before the sink receives records.
        """
        registry, given = env.registry, dict(self.faults.given())
        missing = {
            name: fault.rate
            for name, fault in given.items()
            if self.rate_path(name) not in registry.paths()
        }
        registry.register_faults(self.sim_id, self.name, missing)
        rates = {name: registry.get(self.rate_path(name)) for name in given}
        rng = self.rng
        if rng is None:
            sequence = np.random.SeedSequence(
                self.seed, spawn_key=stream_key(f"faults.{self.name}")
            )
            rng = np.random.default_rng(sequence)
        stage = FaultStage(
            env,
            self.faults,
            {
                name: functools.partial(getattr, held, "value")
                for name, held in rates.items()
            },
            send,
            rng,
            self.evaluate,
        )
        faults_of = {self.rate_path(name): name for name in given}

        def label(path: str, old: Any, new: Any) -> None:
            record = {"fault": faults_of[path], "sink": self.name}
            env.publish_label(record, path=path, old=old, new=new)

        started = False
        # When a rate was last changed by a step that publishes a record of its own
        own_record: Dict[str, float] = {}

        def changed(change: Any) -> None:
            # Before the faults start, a change has no effect: `first` gives the rate
            if change.path not in faults_of:
                return
            if env.labels_change:
                own_record[change.path] = env.now
            elif started and change.changed:
                label(change.path, change.old, change.new)

        def first() -> Iterator[Any]:
            nonlocal started
            yield env.internal_timeout(warmup)
            started = True
            for path, name in faults_of.items():
                if rates[name].value > 0 and own_record.get(path) != env.now:
                    label(path, 0.0, rates[name].value)

        def report() -> None:
            for counter, count in stage.counts.items():
                path = f"system.faults.{self.name}.{counter}"
                env.publish_telemetry(path, count)

        registry.on_change.append(changed)
        env.start_internal(first())
        stage.report_with(report, self.faults.report_interval)
        return stage
