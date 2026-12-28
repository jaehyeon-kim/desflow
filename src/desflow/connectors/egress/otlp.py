import asyncio
import hashlib
import logging
import math
import queue
import time
import uuid
from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.metrics.export import (
    Gauge,
    Metric,
    MetricExportResult,
    MetricsData,
    NumberDataPoint,
    ResourceMetrics,
    ScopeMetrics,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExportResult
from opentelemetry.sdk.util.instrumentation import InstrumentationScope
from opentelemetry.trace import SpanContext, SpanKind, Status, StatusCode, TraceFlags

from desflow.connectors._checks import checked_headers, checked_poll
from desflow.connectors._logs import hide_otlp_address
from desflow.connectors.egress.base import BaseEgress, extract_dict

logger = logging.getLogger(__name__)

# How long the batches after a lost one are dropped before the receiver is tried again.
# Each try can take the whole timeout, and a run must not wait for it at every batch.
_REST_SECONDS = 10.0
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_SCOPE = InstrumentationScope("desflow.run")
_KINDS = {
    "resources": "resource",
    "units": "unit",
    "stores": "store",
    "containers": "container",
    "tasks": "task",
    "flows": "flow",
}
# The units of the built-in statistics, as the server's metrics give them
SECONDS = frozenset(
    f"{measure}_{figure}"
    for measure in ("wait", "service")
    for figure in ("mean", "max", "p50", "p95", "p99")
) | {"downtime"}
PERCENT = frozenset({"utilization", "utilization_avg"})


def _nanoseconds(moment: str) -> int:
    """The time of a record in nanoseconds since 1970, with no rounding of a float."""
    since = datetime.fromisoformat(moment) - _EPOCH
    seconds = since.days * 86_400 + since.seconds
    return seconds * 1_000_000_000 + since.microseconds * 1_000


def _metric_of(path: str) -> Tuple[str, str, Dict[str, str]]:
    """The name, the unit and the labels of the metric of a telemetry path."""
    simulation, found, rest = path.partition(".stats.")
    kind, _, rest = rest.partition(".")
    name, _, statistic = rest.rpartition(".")
    if not found or kind not in _KINDS or not name:
        return "desflow.telemetry", "", {"path": path}
    unit = "s" if statistic in SECONDS else "%" if statistic in PERCENT else ""
    labels = {"simulation": simulation, "name": name}
    return f"desflow.{_KINDS[kind]}.{statistic}", unit, labels


class OtlpEgress(BaseEgress):
    """
    Sends a run to an OpenTelemetry receiver over HTTP, as traces and metrics.

    The visit of each entity is a trace. Each task it went through is a span of the
    trace, with a span inside for each time it waited and each time it was served. A
    span is sent when it ends, so the trace of an entity is complete once it has left.
    An entity still in the model at the end of the run is sent with the status
    `unfinished`. Entities belong to the builder API and YAML, so a low-level model
    gives metrics only.

    Each telemetry number is a gauge. A built-in statistic such as
    `Shop.stats.tasks.pack.wait_mean` is the metric `desflow.task.wait_mean` with the
    labels `simulation` and `name`, and any other path is the label `path` of
    `desflow.telemetry`. Events are not sent.

    All times are those of the simulation. A receiver may refuse a time that is far
    from now, as Prometheus does for metrics.

    A receiver that is down or busy is tried again for up to `timeout` seconds. The
    batch is then dropped, and so are those of the next 10 seconds, and the run goes
    on. The log names the number of records lost.

    Attributes:
        endpoint (str): The receiver's address, without `/v1/traces`.
        service_name (str): The service the traces and metrics belong to.
        run_id (Optional[str]): What tells this run from others.
        timeout (float): Seconds a batch may take.

    Examples:
        ```python
        from desflow import OtlpEgress, SimulationContext

        app = SimulationContext.from_yaml("shop.yaml").add_egress(
            OtlpEgress("http://127.0.0.1:4318")
        )
        ```
    """

    # The environment sends the records of `core.visits` to a sink with this set
    takes_visits = True

    def __init__(
        self,
        endpoint: str = "http://127.0.0.1:4318",
        headers: Optional[Mapping[str, str]] = None,
        service_name: str = "desflow",
        run_id: Optional[str] = None,
        timeout: float = 10.0,
    ):
        """
        Initializes the sink. It makes no request.

        Args:
            endpoint: The receiver's address, which starts with `http://` or
                `https://`. `/v1/traces` and `/v1/metrics` are added to it.
            headers: Headers of every request, such as `Authorization`. Those of
                the `OTEL_EXPORTER_OTLP_HEADERS` variable are sent too, and a
                header given here wins.
            service_name: The `service.name` of the traces and metrics.
            run_id: What tells this run from others. The ids of the traces are made
                from it, so two runs with one id write the same traces. A run without
                one gets a random id.
            timeout: Seconds a batch may take, with the tries after a failure.

        Raises:
            ValueError: If an argument has a value it cannot take.
        """
        try:
            parts = urlsplit(endpoint)
            host, port = parts.hostname, parts.port
        except (ValueError, TypeError, AttributeError):
            host = None
        if not host or parts.scheme not in ("http", "https"):
            raise ValueError(
                "endpoint is an address that starts with http:// or https:// and "
                "names a host"
            )
        if parts.query or parts.fragment:
            raise ValueError(
                "endpoint takes no ? or #, because /v1/traces and /v1/metrics are "
                "added to it"
            )
        for name, value in (("service_name", service_name), ("run_id", run_id)):
            if value is None and name == "run_id":
                continue
            if not isinstance(value, str) or not value:
                raise ValueError(f"{name} is text that is not empty, got {value!r}")
        self.endpoint = endpoint.rstrip("/")
        self.headers = checked_headers(headers)
        self.service_name = service_name
        self.run_id = run_id
        self.timeout = checked_poll(timeout, "timeout")
        self._server = f"{parts.scheme}://{host}{f':{port}' if port else ''}"
        self._run = run_id or ""
        self._lost = 0
        self._rest_until = 0.0

    async def run(self, egress_queue: queue.Queue) -> None:
        """
        Sends each batch of the queue until the task is cancelled.

        Args:
            egress_queue: A thread-safe queue of batches from the environment.
        """
        self._run = self.run_id or uuid.uuid4().hex
        self._lost, self._rest_until = 0, 0.0
        logger.info("OtlpEgress sends this run with the run id %s.", self._run)
        self._resource = Resource(
            {"service.name": self.service_name, "service.instance.id": self._run}
        )
        hide_otlp_address(self.endpoint)
        spans = OTLPSpanExporter(
            f"{self.endpoint}/v1/traces", headers=self.headers, timeout=self.timeout
        )
        metrics = OTLPMetricExporter(
            f"{self.endpoint}/v1/metrics", headers=self.headers, timeout=self.timeout
        )
        try:
            while True:
                try:
                    batch = egress_queue.get_nowait()
                except queue.Empty:
                    await asyncio.sleep(0.1)
                    continue
                with self._writing():
                    await self._send(spans, metrics, batch)
        finally:
            spans.shutdown()
            metrics.shutdown()
            if self._lost:
                logger.error(
                    "OtlpEgress lost %d records of this run: %s did not take them.",
                    self._lost,
                    self._server,
                )

    async def _send(self, spans: Any, metrics: Any, batch: list) -> None:
        """Sends the traces and the metrics of one batch, each in its own request."""
        visits, numbers = [], []
        for data in batch:
            record = data if type(data) is dict else extract_dict(data)
            kind = record.get("stream_type")
            if kind == "telemetry":
                numbers.append(record)
            elif kind == "visit":
                visits.append(record)
        found = [span for record in visits for span in self._spans(record)]
        gauges, readings = self._gauges(numbers)
        if found:
            # The exporters block while they try again, and other sinks share this loop
            await self._export(
                lambda: spans.export(found) is SpanExportResult.SUCCESS, len(visits)
            )
        if gauges is not None:
            await self._export(
                lambda: metrics.export(gauges) is MetricExportResult.SUCCESS, readings
            )

    async def _export(self, export: Any, count: int) -> None:
        """Runs one request, unless the receiver has just failed to take another."""
        if time.monotonic() < self._rest_until:
            self._lost += count
            self.lost_records += count
            return
        if await asyncio.to_thread(export):
            return
        self._lost += count
        self.lost_records += count
        self._rest_until = time.monotonic() + _REST_SECONDS
        logger.error(
            "OtlpEgress lost %d records: %s did not take them. It is tried again in "
            "%g s, and the records until then are dropped.",
            count,
            self._server,
            _REST_SECONDS,
        )

    def _id(self, size: int, *parts: Any) -> int:
        """An id of `size` bytes that the same parts of the same run always give."""
        text = "\x1f".join([self._run, *(str(part) for part in parts)])
        digest = hashlib.sha256(text.encode()).digest()
        return int.from_bytes(digest[:size], "big") or 1

    def _spans(self, record: Dict[str, Any]) -> List[ReadableSpan]:
        """The span of a visit or a task, and those of its waits and services."""
        value, key, task = record["value"], record["key"], record["task"]
        # The number alone tells the visits of a run apart
        visit = value["visit"]
        trace = self._id(16, visit)

        def context(*parts: Any) -> SpanContext:
            return SpanContext(
                trace, self._id(8, visit, *parts), False, TraceFlags(TraceFlags.SAMPLED)
            )

        def span(
            name: str,
            own: SpanContext,
            parent: Optional[SpanContext],
            times: Tuple[str, str],
            labels: Dict[str, Any],
            failed: bool = False,
        ) -> ReadableSpan:
            return ReadableSpan(
                name,
                context=own,
                parent=parent,
                resource=self._resource,
                attributes={"desflow.key": key, **labels},
                kind=SpanKind.INTERNAL,
                status=Status(StatusCode.ERROR if failed else StatusCode.UNSET),
                start_time=_nanoseconds(times[0]),
                end_time=_nanoseconds(times[1]),
                instrumentation_scope=_SCOPE,
            )

        status, times = value["status"], (value["started_at"], record["timestamp"])
        failed = status == "failed"
        root = context()
        if task is None:
            labels = {"desflow.arrival": value["arrival"], "desflow.status": status}
            return [span(value["arrival"], root, None, times, labels, failed)]
        own = context(task, record["instance"])
        labels = {
            "desflow.task": task,
            "desflow.instance": str(record["instance"]),
            "desflow.status": status,
        }
        spans = [span(task, own, root, times, labels, failed)]
        for at, (name, start, end) in enumerate(value["phases"]):
            inside = context(task, record["instance"], at)
            spans.append(span(name, inside, own, (start, end), {"desflow.task": task}))
        return spans

    def _gauges(self, records: List[dict]) -> Tuple[Optional[MetricsData], int]:
        """The numbers of the telemetry records of a batch as gauges, and how many there
        are."""
        points: Dict[Tuple[str, str], List[NumberDataPoint]] = defaultdict(list)
        # A path and a time come many times in a batch, and each is read once. The points
        # of a path share their labels, which the exporter only reads
        paths: Dict[str, Tuple[List[NumberDataPoint], Dict[str, str]]] = {}
        moment, at = None, 0
        count = 0
        for record in records:
            value = record.get("value")
            if not isinstance(value, (int, float)) or not math.isfinite(value):
                continue
            path = record["path_id"]
            found = paths.get(path)
            if found is None:
                name, unit, labels = _metric_of(path)
                found = points[(name, unit)], {**labels, "run_id": self._run}
                paths[path] = found
            if record["timestamp"] != moment:
                moment = record["timestamp"]
                at = _nanoseconds(moment)
            count += 1
            found[0].append(NumberDataPoint(found[1], at, at, float(value)))
        if not points:
            return None, 0
        metrics = [
            Metric(name, "", unit, Gauge(gauge))
            for (name, unit), gauge in points.items()
        ]
        scope = ScopeMetrics(_SCOPE, metrics, "")
        return MetricsData([ResourceMetrics(self._resource, [scope], "")]), count
