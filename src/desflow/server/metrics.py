"""Sends the health of the server, or of a worker, and the statistics of its runs to an
OpenTelemetry receiver.

The address, the headers and the interval come from OpenTelemetry's own environment
variables. The SDK collects in a thread of its own, so what needs the database or the
event loop is read by a loop, `Metrics.look`, and the thread takes the last values.

The statistics of the runs do not go through the SDK's instruments. A gauge would go on
sending the last value of a run that has ended, and after 2,000 sets of labels the SDK
counts new ones as one series. `_RunStatistics` gives the SDK finished data instead.
"""

import asyncio
import importlib.util
import logging
import math
import os
import socket
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Tuple,
)

from desflow import __version__
from desflow.connectors._logs import hide_otlp_address
from desflow.server import repositories
from desflow.server.config import Settings
from desflow.server.db import utc_now
from desflow.server.domain import ACTIVE, ENDED, not_responding_since
from desflow.server.readings import PERCENT, READINGS, SECONDS

if TYPE_CHECKING:
    from desflow.server.context import Server
    from desflow.server.runner import Runner

logger = logging.getLogger(__name__)

LOOK_EVERY = 5.0
# How often the metrics are sent when OTEL_METRIC_EXPORT_INTERVAL does not say it
_SEND_EVERY = 15.0
# How long a stopping server waits for the receiver to take the last metrics
_LAST_WAIT = 5.0
# How long after its end a run can still be counted: a worker's clock may differ, and
# the end of a run may have waited for the database
_COUNTED_FOR = timedelta(minutes=10)
_SCOPE = "desflow"
_KINDS = {
    "resources": "resource",
    "units": "unit",
    "stores": "store",
    "containers": "container",
    "tasks": "task",
    "flows": "flow",
}
_UNITS = {SECONDS: "s", PERCENT: "%"}


@dataclass
class _Health:
    """The last values that `Metrics.look` has read; None before the first."""

    active: Optional[Dict[str, int]] = None
    not_responding: Optional[int] = None
    workers: Optional[int] = None
    published: Optional[int] = None
    dropped: Optional[int] = None
    ended: Dict[str, int] = field(default_factory=dict)


class Metrics:
    """The metrics of one server or one worker.

    Args:
        settings: The settings.
        name: The service's name, unless `OTEL_SERVICE_NAME` gives another.
        instance: What tells this process from others of the same name.
        runner: What has the runs of this process, or None when workers have them.
        server: The server, or None for a worker.
    """

    def __init__(
        self,
        settings: Settings,
        name: str,
        instance: str,
        runner: Optional["Runner"],
        server: Optional["Server"] = None,
    ):
        self._runner = runner
        self._server = server
        self._health = _Health()
        # The ended runs that are counted, with the time of their end
        self._counted: Dict[str, datetime] = {}
        if server is not None:
            # A counter has to be there before the first run ends: a receiver sees no
            # increase in a counter whose first value is 1
            self._health.ended = dict.fromkeys(ENDED, 0)
        statistics = runner if settings.run_metrics else None
        self._provider = _provider(name, instance, statistics)
        self._add_instruments()

    def _add_instruments(self) -> None:
        meter = self._provider.get_meter(_SCOPE, __version__)

        def gauge(name: str, read: Callable[[], Any], unit: str, text: str) -> None:
            meter.create_observable_gauge(name, [_observe(read)], unit, text)

        def counter(name: str, read: Callable[[], Any], text: str) -> None:
            meter.create_observable_counter(name, [_observe(read)], "", text)

        if self._runner is not None:
            counter(
                "desflow.records.published",
                lambda: self._health.published,
                "Events and telemetry records that the runs have published.",
            )
            counter(
                "desflow.records.dropped",
                lambda: self._health.dropped,
                "Records left out of the server's pages because a run published too many.",
            )
        if self._server is None:
            return
        gauge(
            "desflow.runs.active",
            lambda: self._health.active,
            "",
            "Runs that have not ended, by status.",
        )
        gauge(
            "desflow.runs.not_responding",
            lambda: self._health.not_responding,
            "",
            "Runs whose simulation has not moved for a while.",
        )
        gauge(
            "desflow.workers",
            lambda: self._health.workers,
            "",
            "Workers that report to the server.",
        )
        gauge(
            "desflow.scheduler.last_pass_age",
            self._since_pass,
            "s",
            "Seconds since the scheduler last looked for due schedules.",
        )
        counter(
            "desflow.runs.ended",
            lambda: self._health.ended,
            "Runs that have ended since the server started, by status.",
        )

    def _since_pass(self) -> float:
        assert self._server is not None
        last = self._server.scheduler_pass_at or self._server.started_at
        return max((utc_now() - last).total_seconds(), 0.0)

    async def look(self) -> None:
        """Reads the values that the next metrics hold."""
        health = self._health
        if self._runner is not None:
            health.published, health.dropped = self._runner.record_counts()
        if self._server is None:
            return
        try:
            await self._look_at_runs(self._server)
        except Exception:
            # An old value would hide that nothing is known now
            health.active = health.not_responding = health.workers = None
            raise

    async def _look_at_runs(self, server: "Server") -> None:
        now = utc_now()
        async with server.database.read() as connection:
            active = await repositories.active_runs(connection)
            ended = await repositories.ended_since(connection, now - _COUNTED_FOR)
            workers, _ = await server.executor.capacity(connection)
        stuck = 0
        for run in active:
            if not_responding_since(run, now, closing=False) is None:
                continue
            # The memory knows better than the row, and only a run that seems to be
            # stuck is worth reading what its worker has written
            live = await server.executor.live(run["run_id"])
            if live is not None:
                run = {**run, "last_step_at": live.last_step_at or run["last_step_at"]}
            closing = live is not None and live.batches_left is not None
            stuck += not_responding_since(run, now, closing) is not None
        health = self._health
        health.active = dict.fromkeys(ACTIVE, 0)
        for run in active:
            health.active[run["status"]] += 1
        health.not_responding = stuck
        health.workers = workers
        for run in ended:
            run_id, at = run["run_id"], run["ended_at"]
            if run_id not in self._counted and at >= server.started_at:
                health.ended[run["status"]] += 1
            self._counted[run_id] = at
        oldest = now - 2 * _COUNTED_FOR
        self._counted = {k: at for k, at in self._counted.items() if at >= oldest}

    async def close(self) -> None:
        """Sends the last values and ends the thread. A receiver that does not answer
        is not waited for longer than a few seconds."""
        try:
            await self.look()
        except Exception:
            logger.debug("The last metrics are not up to date", exc_info=True)
        await asyncio.to_thread(self._close)

    def _close(self) -> None:
        try:
            self._provider.shutdown(timeout_millis=_LAST_WAIT * 1000)
        except Exception as exc:
            logger.warning("The last metrics were not sent: %s", type(exc).__name__)


def open_metrics(
    settings: Settings,
    name: str,
    instance: str,
    runner: Optional["Runner"],
    server: Optional["Server"] = None,
) -> Optional[Metrics]:
    """The metrics of a server or a worker, or None when no address is set for them or
    `OTEL_SDK_DISABLED` is true.

    The address may be set for other programs of the machine, so a missing extra or a
    setting the SDK refuses is logged, and the server starts without metrics.

    Args:
        settings: The settings.
        name: The service's name, unless `OTEL_SERVICE_NAME` gives another.
        instance: What tells this process from others of the same name.
        runner: What has the runs of this process, or None when workers have them.
        server: The server, or None for a worker.
    """
    # The statistics of the runs do not pass through the part that OpenTelemetry's own
    # switch turns off
    off = os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() == "true"
    if off or not settings.metrics:
        return None
    try:
        installed = importlib.util.find_spec("opentelemetry.exporter.otlp.proto.http")
    except ModuleNotFoundError:  # a package above it is missing too
        installed = None
    if installed is None:
        logger.warning(
            "OTEL_EXPORTER_OTLP_ENDPOINT is set, but no metrics are sent, because the "
            'otel extra is not installed. Install it with pip install "desflow[otel]"'
        )
        return None
    try:
        return Metrics(settings, name, instance, runner, server)
    except Exception as exc:
        # The text of the error could hold a header, so it is left out
        logger.warning(
            "No metrics are sent, because OpenTelemetry refuses one of the OTEL_* "
            "settings (%s).",
            type(exc).__name__,
        )
        return None


def service_instance(settings: Settings) -> str:
    """What tells a server from others of its name: its machine and port.

    Args:
        settings: The server's settings.
    """
    return f"{socket.gethostname()}:{settings.port}"


def _observe(read: Callable[[], Any]) -> Callable[[Any], List[Any]]:
    """A callback of an instrument: one value, one for each status, or none."""
    from opentelemetry.metrics import Observation

    def observe(_: Any) -> List[Any]:
        found = read()
        if found is None:
            return []
        if isinstance(found, dict):
            return [Observation(n, {"status": s}) for s, n in list(found.items())]
        return [Observation(found)]

    return observe


def _provider(name: str, instance: str, runner: Optional["Runner"]) -> Any:
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
        OTLPMetricExporter,
    )
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import OTELResourceDetector, Resource

    for variable in (
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    ):
        hide_otlp_address(os.environ.get(variable, ""))
    # What the variables say about the service comes first
    said = OTELResourceDetector().detect().attributes
    ours = {
        "service.name": name,
        "service.version": __version__,
        "service.instance.id": instance,
    }
    resource = Resource.create({k: v for k, v in ours.items() if k not in said})
    every = (
        None if os.environ.get("OTEL_METRIC_EXPORT_INTERVAL") else _SEND_EVERY * 1000
    )
    reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(),
        export_interval_millis=every,
        metric_producers=[] if runner is None else [_run_statistics(runner)],
    )
    return MeterProvider([reader], resource=resource, shutdown_on_exit=False)


def _run_statistics(runner: "Runner") -> Any:
    """What gives the SDK the statistics of the active runs."""
    from opentelemetry.sdk.metrics.export import (
        Gauge,
        Metric,
        MetricProducer,
        NumberDataPoint,
        ScopeMetrics,
    )
    from opentelemetry.sdk.util.instrumentation import InstrumentationScope

    class RunStatistics(MetricProducer):
        """The latest built-in statistics of each run that has not ended."""

        def produce(self, timeout_millis: float = 10_000) -> List[ScopeMetrics]:
            now = time.time_ns()
            points: Dict[Tuple[str, str, str], List[NumberDataPoint]] = defaultdict(
                list
            )
            for run_id, live in runner.active():
                labels = {"simulation": live.simulation, "run_id": run_id}
                for metric, owner, value in statistics_of(live.sim_id, live.readings()):
                    points[metric].append(
                        NumberDataPoint({**labels, "name": owner}, now, now, value)
                    )
            if not points:
                return []
            metrics = [
                Metric(name, description, unit, Gauge(found))
                for (name, unit, description), found in points.items()
            ]
            scope = InstrumentationScope(f"{_SCOPE}.runs", __version__)
            return [ScopeMetrics(scope, metrics, "")]

    return RunStatistics()


def statistics_of(
    sim_id: Optional[str], telemetry: Mapping[str, Any]
) -> Iterator[Tuple[Tuple[str, str, str], str, float]]:
    """The built-in statistics among the readings of a run: the name, the unit and the
    description of the metric, whose statistic it is, and its value.

    Args:
        sim_id: The model's sim id, or None before the run has reported it.
        telemetry: The latest value of each reading.
    """
    prefix = f"{sim_id}.stats."
    for path, value in telemetry.items():
        if sim_id is None or not path.startswith(prefix):
            continue
        kind, _, rest = path[len(prefix) :].partition(".")
        owner, _, statistic = rest.rpartition(".")
        words = READINGS.get(kind, {}).get(statistic)
        if words is None or not owner:
            continue
        if not isinstance(value, (int, float)) or not math.isfinite(value):
            continue
        _, unit, description = words
        name = f"desflow.{_KINDS[kind]}.{statistic}"
        yield (name, _UNITS.get(unit, ""), description), owner, float(value)
