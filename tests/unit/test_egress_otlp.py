"""The OTLP sink, read by a receiver inside the test."""

import gzip
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytest.importorskip("opentelemetry.exporter.otlp.proto.http")

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (  # noqa: E402
    ExportMetricsServiceRequest,
)
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (  # noqa: E402
    ExportTraceServiceRequest,
)

from desflow import InMemoryEgress, OtlpEgress, SimulationContext  # noqa: E402
from desflow.connectors.egress import otlp  # noqa: E402

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


class Receiver:
    """Keeps the spans and the metric points it is sent."""

    def __init__(self):
        self.spans, self.points, self.units = [], [], {}
        self.headers, self.resource, self.answer = None, {}, 200
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                if self.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                receiver.headers = dict(self.headers.items())
                if receiver.answer == 200:
                    receiver.take(self.path, body)
                self.send_response(receiver.answer)
                self.end_headers()

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.http.server_port}"

    def take(self, path, body):
        if path == "/v1/traces":
            for part in ExportTraceServiceRequest.FromString(body).resource_spans:
                self.resource = _labels(part.resource.attributes)
                for scope in part.scope_spans:
                    self.spans.extend(scope.spans)
            return
        assert path == "/v1/metrics"
        for part in ExportMetricsServiceRequest.FromString(body).resource_metrics:
            for scope in part.scope_metrics:
                for metric in scope.metrics:
                    self.units[metric.name] = metric.unit
                    for point in metric.gauge.data_points:
                        labels = _labels(point.attributes)
                        self.points.append((metric.name, labels, point))

    def named(self, name):
        return [span for span in self.spans if span.name == name]


def _labels(attributes):
    return {a.key: a.value.string_value for a in attributes}


def _seconds(nanoseconds):
    """Seconds after the start of the simulation."""
    return nanoseconds / 1e9 - START.timestamp()


def _times(span):
    return (
        pytest.approx(_seconds(span.start_time_unix_nano), abs=0.01),
        pytest.approx(_seconds(span.end_time_unix_nano), abs=0.01),
    )


@pytest.fixture
def receiver():
    found = Receiver()
    thread = threading.Thread(target=found.http.serve_forever, daemon=True)
    thread.start()
    yield found
    found.http.shutdown()
    found.http.server_close()


def _shop(**settings):
    """Two orders at 0 and one packer, so the second waits 4 seconds."""
    app = SimulationContext(
        sim_id="Shop", factor=0, logical_start_time=START, **settings
    )
    app.add_resource("packers", current_cap=1, max_cap=1)
    app.add_arrival("orders", initial=2, gap=1000, spawn="pack")

    @app.task(resource_id="packers", service_time=4, next="ship")
    def pack(instance, entity):
        return {"event_type": "packed"}

    @app.task(service_time=2)
    def ship(instance, entity):
        return {"event_type": "shipped"}

    return app


def test_a_visit_is_a_trace_with_its_tasks_waits_and_services(receiver):
    app = _shop().add_egress(OtlpEgress(receiver.url, run_id="r1"))
    app.run(until=30)
    first, second = sorted(receiver.named("orders"), key=lambda s: s.end_time_unix_nano)
    assert _times(first) == (0, 6)
    assert _times(second) == (0, 10)
    assert not first.parent_span_id and first.trace_id != second.trace_id
    of_second = [s for s in receiver.spans if s.trace_id == second.trace_id]
    pack = next(s for s in of_second if s.name == "pack")
    ship = next(s for s in of_second if s.name == "ship")
    assert pack.parent_span_id == ship.parent_span_id == second.span_id
    inside = [s for s in of_second if s.parent_span_id == pack.span_id]
    assert [(s.name, _times(s)) for s in inside] == [
        ("wait", (0, 4)),
        ("service", (4, 8)),
    ]
    labels = _labels(second.attributes)
    assert labels["desflow.key"] == "orders-2"
    assert labels["desflow.status"] == "finished"
    assert receiver.resource == {"service.name": "desflow", "service.instance.id": "r1"}
    ids = [s.span_id for s in receiver.spans]
    assert len(ids) == len(set(ids))


def test_an_entity_in_the_model_at_the_end_is_unfinished(receiver):
    _shop().add_egress(OtlpEgress(receiver.url)).run(until=7)
    status = {
        _labels(s.attributes)["desflow.key"]: _labels(s.attributes)["desflow.status"]
        for s in receiver.named("orders")
    }
    assert status == {"orders-1": "finished", "orders-2": "unfinished"}
    open_pack = receiver.named("pack")[-1]
    assert _labels(open_pack.attributes)["desflow.status"] == "unfinished"
    assert _times(open_pack) == (0, 7)


def test_a_failed_task_and_its_visit_are_errors(receiver):
    app = SimulationContext(sim_id="Shop", factor=0, logical_start_time=START)
    app.add_arrival("orders", initial=1, gap=1000, spawn="check")

    @app.task(service_time=1, fail="t > 0")
    def check(instance, entity):
        return {}

    app.add_egress(OtlpEgress(receiver.url))
    app.run(until=5, on_unhandled_failure="continue")
    assert {(s.name, s.status.code) for s in receiver.spans if s.name != "service"} == {
        ("check", 2),
        ("orders", 2),
    }


def test_an_order_that_gives_up_has_only_a_wait(receiver):
    app = SimulationContext(sim_id="Shop", factor=0, logical_start_time=START)
    app.add_resource("packers", current_cap=1, max_cap=1)
    app.add_arrival("orders", initial=2, gap=1000, spawn="pack")

    @app.task(resource_id="packers", service_time=9, patience=3)
    def pack(instance, entity):
        return {}

    app.add_egress(OtlpEgress(receiver.url)).run(until=20)
    left = next(
        s
        for s in receiver.named("pack")
        if _labels(s.attributes)["desflow.status"] == "reneged"
    )
    inside = [s for s in receiver.spans if s.parent_span_id == left.span_id]
    assert [(s.name, _times(s)) for s in inside] == [("wait", (0, 3))]


def test_two_runs_share_no_trace_and_one_run_id_repeats_them(receiver):
    def traces(run_id):
        receiver.spans.clear()
        _shop().add_egress(OtlpEgress(receiver.url, run_id=run_id)).run(until=30)
        return {(s.trace_id, s.span_id) for s in receiver.spans}

    assert traces("a") == traces("a")
    assert not traces("a") & traces("b")
    assert not traces(None) & traces(None)


def test_statistics_are_gauges_at_the_times_of_the_simulation(receiver):
    app = _shop().with_stats("typical", interval=5)
    app.add_resource("clerks", units={"ana": {}})
    app.add_egress(OtlpEgress(receiver.url, run_id="r1")).run(until=10)
    found = [
        (labels, _seconds(point.time_unix_nano), point.as_double)
        for name, labels, point in receiver.points
        if name == "desflow.resource.utilization"
    ]
    labels = {"simulation": "Shop", "name": "packers", "run_id": "r1"}
    assert found[0] == (labels, pytest.approx(5, abs=0.01), 100.0)
    assert receiver.units["desflow.resource.utilization"] == "%"
    assert receiver.units["desflow.task.wait_mean"] == "s"
    units = {p[1]["name"] for p in receiver.points if p[0] == "desflow.unit.capacity"}
    assert units == {"clerks.ana"}


def test_other_telemetry_keeps_its_path_and_text_is_left_out(receiver):
    app = SimulationContext(sim_id="Shop", factor=0, logical_start_time=START)

    def probe(context):
        context.env.publish_telemetry("belt.speed", 3)
        context.env.publish_telemetry("belt.state", "running")
        yield context.env.timeout(1)

    app.add_process(probe).add_egress(OtlpEgress(receiver.url)).run(until=2)
    found = {labels.get("path"): p.as_double for _, labels, p in receiver.points}
    assert found == {"belt.speed": 3.0}


def test_no_other_sink_receives_a_visit(receiver):
    memory, alone = InMemoryEgress(), InMemoryEgress()
    _shop().add_egress(memory).add_egress(OtlpEgress(receiver.url)).run(until=30)
    _shop().add_egress(alone).run(until=30)
    assert memory.table().to_pylist() == alone.table().to_pylist()


def test_visits_that_end_in_the_warm_up_are_not_sent(receiver):
    _shop(warmup=7).add_egress(OtlpEgress(receiver.url)).run(until=30)
    keys = [_labels(s.attributes)["desflow.key"] for s in receiver.named("orders")]
    assert keys == ["orders-2"]


def test_a_receiver_that_is_down_does_not_stop_the_run(receiver, caplog):
    receiver.http.shutdown()
    receiver.http.server_close()
    sink = OtlpEgress(receiver.url, timeout=1)
    started = time.monotonic()
    _shop().add_egress(sink, batch_size=1).run(until=30)
    assert time.monotonic() - started < 10
    # Two visits with two tasks each
    assert sink._lost == 6
    assert "OtlpEgress lost" in caplog.text


def test_it_is_tried_again_after_the_rest(receiver, monkeypatch):
    monkeypatch.setattr(otlp, "_REST_SECONDS", 0.0)
    receiver.answer = 400
    sink = OtlpEgress(receiver.url, timeout=1)
    _shop().add_egress(sink).run(until=30)
    assert sink._lost == 6
    receiver.answer = 200
    _shop().add_egress(sink).run(until=30)
    assert sink._lost == 0 and len(receiver.named("orders")) == 2


@pytest.mark.parametrize(
    "address",
    ["/token-1234", "/token-1234%20%7eé b"],
)
@pytest.mark.parametrize("answer", [401, None])
def test_the_path_of_the_address_is_never_logged(receiver, answer, address, caplog):
    """The exporters log the address of a receiver that refuses a batch or is down."""
    receiver.answer = answer or 200
    if answer is None:
        receiver.http.shutdown()
        receiver.http.server_close()
    with caplog.at_level("DEBUG"):
        _shop().add_egress(OtlpEgress(receiver.url + address, timeout=1)).run(until=30)
    assert "OtlpEgress lost" in caplog.text
    assert "token-1234" not in caplog.text


def test_headers_are_sent_and_never_logged(receiver, caplog):
    sink = OtlpEgress(receiver.url, headers={"Authorization": "Bearer hidden-1"})
    receiver.answer = 401
    with caplog.at_level("DEBUG"):
        _shop().add_egress(sink).run(until=30)
    assert receiver.headers["authorization"] == "Bearer hidden-1"
    assert "hidden-1" not in caplog.text


@pytest.mark.parametrize(
    "arguments, words",
    [
        ({"endpoint": "127.0.0.1:4318"}, "starts with http"),
        ({"endpoint": "http://127.0.0.1:4318?key=1"}, "takes no"),
        ({"service_name": ""}, "service_name is text"),
        ({"run_id": 7}, "run_id is text"),
        ({"timeout": 0}, "timeout"),
        ({"headers": {"A b": "c"}}, "not the name of an HTTP header"),
    ],
)
def test_a_wrong_argument_is_refused(arguments, words):
    with pytest.raises(ValueError, match=words):
        OtlpEgress(**arguments)


@pytest.mark.parametrize("when", ["labels", "trace"])
def test_it_is_no_sink_of_labels_or_of_the_event_trace(when):
    with pytest.raises(ValueError, match="cannot be a sink"):
        _shop().add_egress(OtlpEgress(), when=when)


def test_the_units_are_those_of_the_server():
    pytest.importorskip("nicegui")
    from desflow.server import readings

    for kind in readings.READINGS.values():
        for statistic, (_, unit, _) in kind.items():
            assert (statistic in otlp.SECONDS) is (unit == readings.SECONDS), statistic
            assert (statistic in otlp.PERCENT) is (unit == readings.PERCENT), statistic


def test_the_numbers_of_a_batch_keep_their_path_time_and_order():
    """Each number has the labels of its own path and its own time, in the order of the
    batch, and what is no finite number is left out."""
    sink = OtlpEgress(run_id="r1")
    sink._resource = None
    first, second = "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:01.5+00:00"
    pack, load = "Shop.stats.tasks.pack.wait_mean", "Shop.stats.tasks.load.wait_mean"
    given = [
        (pack, first, 1),
        (load, first, 2.5),
        (pack, second, 3),
        ("other", first, 4),
        (pack, second, "text"),
        (load, second, float("nan")),
        (load, first, 5),
    ]
    data, count = sink._gauges(
        [
            {"stream_type": "telemetry", "path_id": p, "timestamp": t, "value": v}
            for p, t, v in given
        ]
    )
    waits, others = data.resource_metrics[0].scope_metrics[0].metrics
    start = 1_767_225_600 * 10**9
    labels = {"simulation": "Shop", "run_id": "r1"}
    assert count == 5
    assert (waits.name, waits.unit) == ("desflow.task.wait_mean", "s")
    assert [
        (dict(p.attributes), p.time_unix_nano - start, p.value)
        for p in waits.data.data_points
    ] == [
        ({**labels, "name": "pack"}, 0, 1.0),
        ({**labels, "name": "load"}, 0, 2.5),
        ({**labels, "name": "pack"}, 1_500_000_000, 3.0),
        ({**labels, "name": "load"}, 0, 5.0),
    ]
    assert [(dict(p.attributes), p.value) for p in others.data.data_points] == [
        ({"path": "other", "run_id": "r1"}, 4.0)
    ]
