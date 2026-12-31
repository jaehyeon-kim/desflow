"""The metrics a server and a worker send, read by a receiver inside the test."""

import asyncio
import gzip
import logging
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytest.importorskip("nicegui")
pytest.importorskip("opentelemetry.exporter.otlp.proto.http")

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (  # noqa: E402
    ExportMetricsServiceRequest,
)
from server_caller import PACKERS, Caller  # noqa: E402

from desflow.connectors._logs import hide_otlp_address  # noqa: E402
from desflow.server import metrics as metrics_module  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.live import LiveRun  # noqa: E402
from desflow.server.metrics import open_metrics, statistics_of  # noqa: E402


class Receiver:
    """Takes OTLP metrics over HTTP and keeps the last value of each series."""

    def __init__(self):
        self.series, self.units, self.resource, self.requests = {}, {}, {}, 0
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                if self.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                receiver.take(ExportMetricsServiceRequest.FromString(body))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.http.server_port}"

    def take(self, request):
        latest = {}
        for part in request.resource_metrics:
            self.resource = {
                a.key: a.value.string_value for a in part.resource.attributes
            }
            for scope in part.scope_metrics:
                for metric in scope.metrics:
                    self.units[metric.name] = metric.unit
                    data = getattr(metric, metric.WhichOneof("data"))
                    for point in data.data_points:
                        labels = {a.key: a.value.string_value for a in point.attributes}
                        key = (metric.name, *(v for _, v in sorted(labels.items())))
                        latest[key] = getattr(point, point.WhichOneof("value"))
        self.series = latest
        self.requests += 1


@pytest.fixture
def receiver(monkeypatch):
    found = Receiver()
    thread = threading.Thread(target=found.http.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setattr(metrics_module, "LOOK_EVERY", 0.1)
    monkeypatch.setattr("desflow.server.app.LOOK_EVERY", 0.1)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", found.url)
    monkeypatch.setenv("OTEL_METRIC_EXPORT_INTERVAL", "200")
    yield found
    found.http.shutdown()
    found.http.server_close()


def test_a_server_sends_its_health_and_the_statistics_of_its_runs(serving, receiver):
    with serving(OTEL_EXPORTER_OTLP_ENDPOINT=receiver.url) as client:
        api = Caller(client)
        # The counter of ended runs is there before a run ends, so a receiver sees the
        # first one. The active runs follow after the first look at the database
        seen = api.wait(
            lambda: receiver.series, lambda s: ("desflow.runs.active", "running") in s
        )
        assert seen["desflow.runs.ended", "failed"] == 0
        assert seen["desflow.runs.active", "running"] == 0
        assert ("desflow.scheduler.last_pass_age",) in seen
        paced = PACKERS.replace("factor: 0\n", "factor: 1\n")
        api.upload("shop", {"main.yaml": paced.encode()})
        run_id = api.start("shop")
        key = ("desflow.resource.capacity", "packers", run_id, "shop")
        seen = api.wait(lambda: receiver.series, lambda s: key in s)
        assert seen[key] == 3
        assert receiver.units["desflow.resource.utilization"] == "%"
        assert receiver.units["desflow.scheduler.last_pass_age"] == "s"
        api("POST", f"/runs/{run_id}/stop", 202)
        api.until(run_id, "stopped")
        # The series of a run that has ended stop, and the counters stay
        seen = api.wait(
            lambda: receiver.series,
            lambda s: key not in s and s["desflow.runs.ended", "stopped"] == 1,
        )
        assert seen["desflow.records.published",] > 0
    assert receiver.resource["service.name"] == "desflow-server"
    assert receiver.resource["service.instance.id"].endswith(":8090")


def test_the_statistics_of_the_runs_can_be_left_out(serving, receiver):
    env = {"OTEL_EXPORTER_OTLP_ENDPOINT": receiver.url}
    with serving(**env, DESFLOW_OTEL_RUN_METRICS="off") as client:
        api = Caller(client)
        paced = PACKERS.replace("factor: 0\n", "factor: 1\n")
        api.upload("shop", {"main.yaml": paced.encode()})
        run_id = api.start("shop")
        api.until(run_id, "running")
        api.wait(
            lambda: receiver.series.get(("desflow.records.published",), 0),
            lambda count: count > 0,
        )
        assert not [key for key in receiver.series if run_id in key]
        api("POST", f"/runs/{run_id}/stop", 202)


def test_a_server_without_an_address_opens_no_metrics(monkeypatch):
    monkeypatch.setattr(metrics_module, "Metrics", None)
    assert open_metrics(read_settings({}), "desflow-server", "a", None) is None


def test_the_switch_of_opentelemetry_turns_the_metrics_off(monkeypatch):
    settings = read_settings({"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:9"})
    monkeypatch.setattr(metrics_module, "Metrics", None)
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    assert open_metrics(settings, "desflow-server", "a", None) is None


def test_the_query_of_the_metrics_address_is_never_logged(monkeypatch, caplog):
    address = "http://127.0.0.1:9/v1/metrics?key=token-1234"
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", address)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TIMEOUT", "1")
    metrics = open_metrics(
        read_settings({"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": address}),
        "desflow-worker",
        "w1",
        Runs(1),
    )
    with caplog.at_level("DEBUG"):
        asyncio.run(metrics.close())
    assert "127.0.0.1" in caplog.text
    assert "token-1234" not in caplog.text


def test_a_missing_extra_and_a_refused_setting_leave_the_server_running(
    monkeypatch, caplog
):
    settings = read_settings({"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:9"})
    monkeypatch.setenv("OTEL_METRIC_EXPORT_INTERVAL", "0")
    assert open_metrics(settings, "desflow-server", "a", None) is None
    assert "refuses one of the OTEL_* settings" in caplog.text
    caplog.clear()
    # With no part of OpenTelemetry installed, the lookup fails on the first package
    for name in [n for n in sys.modules if n.split(".")[0] == "opentelemetry"]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "opentelemetry", None)
    assert open_metrics(settings, "desflow-server", "a", None) is None
    assert 'pip install "desflow[otel]"' in caplog.text


def test_the_traceback_of_a_failed_export_hides_the_address(caplog):
    hide_otlp_address("http://127.0.0.1:9/token-5678/v1/metrics?key=token-1234")
    log = logging.getLogger("opentelemetry.sdk.metrics._internal.export")
    try:
        raise OSError("no route to /token-5678/v1/metrics?key=token-1234")
    except OSError:
        log.exception("Exception while exporting metrics")
    assert "OSError: no route to /...?" in caplog.text
    assert "token" not in caplog.text


class Runs:
    """Stands in for the runner: many runs, each with the readings of one resource."""

    def __init__(self, count):
        self.found = []
        for number in range(count):
            live = LiveRun()
            live.simulation, live.sim_id = "shop", "Shop"
            live.telemetry = {"Shop.stats.resources.packers.in_use": number}
            self.found.append((f"run-{number}", live))

    def active(self):
        return self.found

    def record_counts(self):
        return len(self.found), 0


def test_more_than_2000_series_are_all_sent(receiver):
    settings = read_settings({"OTEL_EXPORTER_OTLP_ENDPOINT": receiver.url})
    metrics = open_metrics(settings, "desflow-worker", "w1", Runs(2500))
    asyncio.run(metrics.close())
    sent = {key[2]: value for key, value in receiver.series.items() if len(key) == 4}
    assert sent == {f"run-{number}": number for number in range(2500)}
    assert receiver.series["desflow.records.published",] == 2500
    assert receiver.resource["service.name"] == "desflow-worker"


def test_the_variables_name_the_service_and_add_to_it(receiver, monkeypatch):
    monkeypatch.setenv("OTEL_SERVICE_NAME", "shops")
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "team=data")
    settings = read_settings({"OTEL_EXPORTER_OTLP_ENDPOINT": receiver.url})
    asyncio.run(open_metrics(settings, "desflow-worker", "w1", Runs(1)).close())
    assert receiver.resource["service.name"] == "shops"
    assert receiver.resource["team"] == "data"
    assert receiver.resource["service.instance.id"] == "w1"


def test_a_receiver_that_is_down_does_not_hold_the_end(monkeypatch):
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:9")
    settings = read_settings({"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:9"})
    metrics = open_metrics(settings, "desflow-worker", "w1", Runs(1))
    start = time.monotonic()
    asyncio.run(metrics.close())
    assert time.monotonic() - start < 15


def test_only_the_built_in_statistics_are_metrics():
    readings = {
        "Shop.stats.resources.main.packers.utilization": 50,
        "Shop.stats.tasks.pack.wait_mean": 1.5,
        "Shop.stats.units.clerks.ana.in_use": 1,
        "Shop.stats.resources.packers.capacity": None,
        "Shop.stats.resources.packers.in_use": float("inf"),
        "Shop.stats.resources.packers.unknown": 1,
        "Shop.stats.capacity": 1,
        "Shop.my_own_reading": 3,
        "Shop2.stats.tasks.pack.finished": 3,
    }
    found = [(m[0], m[1], owner, v) for m, owner, v in statistics_of("Shop", readings)]
    assert found == [
        ("desflow.resource.utilization", "%", "main.packers", 50.0),
        ("desflow.task.wait_mean", "s", "pack", 1.5),
        ("desflow.unit.in_use", "", "clerks.ana", 1.0),
    ]
    assert list(statistics_of(None, readings)) == []


def test_a_bracket_in_an_address_is_hidden_as_the_client_writes_it(caplog):
    hide_otlp_address("http://collector/v1?token=a[b]c")
    log = logging.getLogger("urllib3.connectionpool")
    with caplog.at_level(logging.DEBUG, logger=log.name):
        log.debug('http://collector "POST /v1?token=a%5Bb%5Dc" 200')
    assert "a%5Bb%5Dc" not in caplog.text
