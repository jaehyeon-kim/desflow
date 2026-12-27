"""The sinks and sources a model's records go to and come from.

`Sinks` holds what a model declares: one `Sink` record per egress provider, the
ingress providers, the batching defaults of `with_batching` and the statistics of
`with_stats`. The run's environment takes the sinks in `setup_egress`, whose
arguments are lists matched by position, so `Sinks` makes those lists in one place.
"""

import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Union

from desflow.config import DEFAULT_STATS_INTERVAL, DEFAULT_STATS_LEVEL
from desflow.models.faults import Faults

if TYPE_CHECKING:
    from desflow.core.environment import DynamicRealtimeEnvironment
    from desflow.core.faults import SinkFaults


# The names of `when` that need nothing but the record. A sink that takes visits
# receives them in place of events
BY_STREAM: Dict[str, Callable[[dict], bool]] = {
    "events": lambda record: record["stream_type"] in ("event", "visit"),
    "telemetry": lambda record: record["stream_type"] == "telemetry",
}


def lost_text(lost: Dict[str, int]) -> str:
    """Says which sinks lost records, for the end of a run.

    Args:
        lost: The `lost_records` of the environment, not empty.

    Returns:
        str: One sentence that names each sink.
    """
    parts = [
        f"{name} did not write {count} record{'' if count == 1 else 's'}"
        if count
        else f"{name} did not finish its last write"
        for name, count in lost.items()
    ]
    return f"Records of this run are lost: {'; '.join(parts)}. The log says why"


@dataclass(frozen=True)
class Sink:
    """One egress provider and its settings.

    Attributes:
        provider: The connector, which subclasses `BaseEgress`.
        predicate: Takes one record and returns True to send it to the provider; None
            sends every record.
        batch_size: Records the provider buffers before a flush; None uses the
            default of `with_batching`.
        flush_interval: Simulation seconds the provider waits before a flush; None
            uses the default.
        label: Whether it is a labels sink, which takes the ground-truth records
            only.
        trace: Whether it is a trace sink, which takes the event trace only.
        envelope: Whether it writes each record whole; False writes each event's
            value alone.
        faults: Its delivery faults; None sends each record once and in order.
    """

    provider: Any
    predicate: Optional[Callable[[Dict[str, Any]], bool]] = None
    batch_size: Optional[int] = None
    flush_interval: Optional[float] = None
    label: bool = False
    trace: bool = False
    envelope: bool = True
    faults: "Optional[SinkFaults]" = None


def sink_name(name: Optional[str], names: List[str]) -> str:
    """The name of a sink: the given one, or its position.

    Args:
        name: The name, or None.
        names: The names of the sinks before it.

    Returns:
        str: The name.

    Raises:
        ValueError: If it cannot be a part of a path, or another sink has it.
    """
    if name is None:
        return str(len(names))
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", name):
        raise ValueError(
            f"an egress name starts with a letter and holds letters, digits, _ and "
            f"-, got {name!r}"
        )
    if name in names:
        raise ValueError(f"two egress providers have the name {name!r}")
    return name


class Sinks:
    """A model's egress and ingress providers, their batching and its statistics.

    Attributes:
        egress: One `Sink` per egress provider, in the order they were added.
        names: The name of each, in the same order.
        faults: The delivery faults the model declares, by the sink's name.
        ingress: The ingress providers.
        decisions: What answers the decisions of tasks, each under its name.
        batch_size: The default batch size of a sink.
        flush_interval: The default flush interval of a sink.
        max_queued_batches: How many batches may wait for the egress threads.
        drain_stall_seconds: How long teardown waits once the queues stop shrinking.
        stats_level: The level of the built-in statistics.
        stats_interval: How often the statistics are published, in seconds.
        stats_on_change: Whether the statistics are published at each request and
            release.
        stats_trace: Whether the event trace is on.
    """

    def __init__(self) -> None:
        self.egress: List[Sink] = []
        self.names: List[str] = []
        self.faults: Dict[str, Faults] = {}
        self.ingress: List[Any] = []
        self.decisions: Dict[str, Any] = {}
        self.batch_size = 500
        self.flush_interval = 1.0
        self.max_queued_batches = 2000
        self.drain_stall_seconds = 30.0
        self.stats_level = DEFAULT_STATS_LEVEL
        self.stats_interval = DEFAULT_STATS_INTERVAL
        self.stats_on_change = False
        self.stats_trace = False

    def checked_name(self, name: Optional[str]) -> str:
        """The name of the next sink: the given one, or its position.

        Args:
            name: The name, or None.

        Raises:
            ValueError: If it cannot be a part of a path, or another sink has it.
        """
        return sink_name(name, self.names)

    def fault_rates(self) -> Dict[str, Dict[str, float]]:
        """The starting rate of each fault, by the sink's name, also of the sinks that
        a preview has replaced, whose paths a scenario step can still name."""
        return {
            name: {fault: settings.rate for fault, settings in faults.given()}
            for name, faults in self.faults.items()
        }

    @property
    def traces(self) -> bool:
        """Whether a trace sink was added."""
        return any(sink.trace for sink in self.egress)

    def setup_egress(
        self,
        env: "DynamicRealtimeEnvironment",
        warmup: Optional[float],
        lag_monitor_interval: Union[float, str, None],
        sim_id: str,
        sampler: Any,
        evaluate: Callable[[Any], Any],
    ) -> None:
        """Starts the run's egress with every sink, through `setup_egress`.

        Args:
            env: The run's environment.
            warmup: The context's `warmup`.
            lag_monitor_interval: How often the lag is published, or "auto".
            sim_id: The simulation's id, for the paths of the fault rates.
            sampler: The run's sampler, for the random sequences of the faults.
            evaluate: Gives the value of a generator in a fault's settings.
        """
        env.setup_egress(
            [sink.provider for sink in self.egress],
            batch_size=self.batch_size,
            flush_interval=self.flush_interval,
            max_queued_batches=self.max_queued_batches,
            drain_stall_seconds=self.drain_stall_seconds,
            predicates=[sink.predicate for sink in self.egress],
            batch_sizes=[sink.batch_size for sink in self.egress],
            flush_intervals=[sink.flush_interval for sink in self.egress],
            labels=[sink.label for sink in self.egress],
            traces=[sink.trace for sink in self.egress],
            envelopes=[sink.envelope for sink in self.egress],
            faults=[
                sink.faults
                and replace(
                    sink.faults,
                    sim_id=sim_id,
                    rng=sampler.generator(f"faults.{sink.faults.name}"),
                    evaluate=evaluate,
                )
                for sink in self.egress
            ],
            warmup=warmup,
            lag_monitor_interval=lag_monitor_interval,
        )
