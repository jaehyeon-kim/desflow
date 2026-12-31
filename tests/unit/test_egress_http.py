"""The HTTP sink against a server in the test's own process."""

import asyncio
import json
import logging
import queue
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import orjson
import pytest

from desflow import HttpEgress, SimulationContext
from desflow.connectors.egress import http as http_module


class Server:
    """Answers each request with the next of `answers`, then with 200."""

    def __init__(self):
        self.requests, self.answers, self.delay = [], [], 0.0
        self.running = self.most = 0
        lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def answer(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                with lock:
                    outer.running += 1
                    outer.most = max(outer.most, outer.running)
                    outer.requests.append(
                        (self.command, self.path, dict(self.headers), json.loads(body))
                    )
                    status, headers, wait = (
                        *(outer.answers or [(200,)]).pop(0),
                        {},
                        0,
                    )[:3]
                    if isinstance(headers, (int, float)):
                        headers, wait = {}, headers
                time.sleep(wait or outer.delay)
                with lock:
                    outer.running -= 1
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", "0")
                self.end_headers()

            do_POST = do_PUT = answer

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.http.server_port}"
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

    def records(self):
        found = []
        for _, _, _, body in self.requests:
            found += body if isinstance(body, list) else [body]
        return [r.get("value", r).get("n") for r in found]


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(http_module, "FIRST_DELAY", 0.05)
    made = Server()
    yield made
    made.http.shutdown()
    made.http.server_close()


def send(sink, count=6, **options):
    """A run at factor 0 that publishes `count` events and one statistic."""
    context = SimulationContext("Shop", factor=0)

    def publish(context):
        for n in range(count):
            yield context.env.timeout(1)
            context.env.publish_event("k", {"n": n, "__table__": "t"})
        context.env.publish_telemetry("level", 1.5)

    context.add_process(publish)
    context.add_egress(sink, **options)
    context.run(until=count + 1)


def test_a_batch_is_one_request(server):
    sink = HttpEgress(
        server.url + "/in?a=1", headers={"X-Key": "s3cret"}, params={"b": "2"}
    )
    send(sink)
    ((method, path, headers, body),) = server.requests
    assert (method, path) == ("POST", "/in?a=1&b=2")
    assert headers["X-Key"] == "s3cret"
    assert headers["Content-Type"] == "application/json"
    assert [r["stream_type"] for r in body] == ["event"] * 6 + ["telemetry"]
    assert [r["value"] for r in body[:6]] == [{"n": n} for n in range(6)]


def test_each_record_is_a_request_and_max_in_flight_bounds_them(server):
    server.delay = 0.05
    send(HttpEgress(server.url, "put", batch=False, max_in_flight=3), envelope=False)
    assert sorted(server.records()) == list(range(6))
    assert all(r[0] == "PUT" and r[3] == {"n": r[3]["n"]} for r in server.requests)
    assert server.most == 3
    server.requests.clear()
    send(HttpEgress(server.url, batch=False, max_in_flight=1), envelope=False)
    assert server.records() == list(range(6))


@pytest.mark.parametrize("answer", [(429,), (500,), (503,)])
def test_a_busy_server_is_asked_again(server, answer, caplog):
    server.answers = [answer, answer]
    send(HttpEgress(server.url))
    assert len(server.requests) == 3
    assert server.requests[0][3] == server.requests[2][3]
    assert caplog.text.count(f"answered {answer[0]}. Retrying") == 2
    assert "lost" not in caplog.text


@pytest.mark.parametrize(
    "answer", [(400,), (401,), (404,), (301, {"Location": "/token-1234"})]
)
def test_a_refusal_is_logged_with_its_records_and_not_sent_again(
    server, answer, caplog
):
    server.answers = [answer]
    # A program may log at INFO, where httpx names the address of each request
    caplog.set_level("INFO")
    caplog.set_level("INFO", logger="httpx")
    # The headers of an answer are logged at DEBUG
    caplog.set_level("DEBUG", logger="httpcore")
    send(HttpEgress(server.url + "/token-1234", params={"key": "s3cret"}))
    assert len(server.requests) == 1
    assert (
        f"HttpEgress lost 7 records: {server.url} answered {answer[0]}" in caplog.text
    )
    assert "s3cret" not in caplog.text and "token-1234" not in caplog.text
    # The requests of the rest of the program are logged as before
    httpx.post(server.url, json=[])
    assert f"HTTP Request: POST {server.url}" in caplog.text


def test_a_timeout_is_tried_again_and_can_deliver_twice(server, caplog):
    server.answers = [(200, 3.0)]
    send(HttpEgress(server.url, timeout=1.0))
    assert len(server.requests) == 2
    assert "did not answer within 1 s" in caplog.text


@pytest.mark.parametrize(
    "header,least,most",
    [("1", 1, 30), ("Wed, 21 Oct 2015 07:28:00 GMT", 0, 0), ("9999", 30, 30)],
)
def test_retry_after_sets_the_wait(header, least, most):
    import httpx

    wait = http_module._retry_after(
        httpx.Response(429, headers={"Retry-After": header})
    )
    assert wait is not None and least <= wait <= most
    for unread in ("", "soon", "-1", "1.5"):
        answer = httpx.Response(429, headers={"Retry-After": unread})
        assert http_module._retry_after(answer) is None


def test_the_run_waits_for_retry_after(server):
    server.answers = [(429, {"Retry-After": "1"})]
    began = time.monotonic()
    send(HttpEgress(server.url))
    assert len(server.requests) == 2 and time.monotonic() - began >= 1


def test_a_server_that_is_down_at_the_end_loses_the_records_soon(server, caplog):
    url = server.url
    server.http.shutdown()
    server.http.server_close()
    began = time.monotonic()
    send(HttpEgress(url, batch=False))
    assert time.monotonic() - began < 10
    assert "HttpEgress could not write at teardown" in caplog.text


def test_a_server_that_stays_busy_at_the_end_is_given_up(server, monkeypatch, caplog):
    monkeypatch.setattr(http_module, "ENDING_SECONDS", 0.5)
    server.answers = [(503,)] * 1000
    began = time.monotonic()
    send(HttpEgress(server.url))
    assert time.monotonic() - began < 10
    assert "HttpEgress could not write at teardown" in caplog.text


def test_teardown_waits_while_a_slow_server_takes_requests(server, caplog):
    """One batch of many requests takes longer than the limit without progress."""
    server.delay = 0.2
    context = SimulationContext("Shop", factor=0)

    def publish(context):
        context.env.egress_drain_stall_seconds = 0.6
        for n in range(20):
            yield context.env.timeout(1)
            context.env.publish_event("k", {"n": n})

    context.add_process(publish)
    sink = HttpEgress(server.url, batch=False, max_in_flight=2)
    context.add_egress(sink)
    context.run(until=30)
    assert sorted(server.records()) == list(range(20))
    assert "stopped" not in caplog.text
    assert sink.active_tasks == 0


def test_a_record_json_cannot_hold_costs_only_itself(server, caplog):
    import asyncio

    sink = HttpEgress(server.url)
    batches = queue.Queue()
    batches.put(
        [
            {"stream_type": "event", "key": "a", "value": {"n": object()}},
            {"stream_type": "event", "key": "b", "value": {"n": 1}},
        ]
    )

    async def drive():
        task = asyncio.create_task(sink.run(batches))
        while not server.requests:
            await asyncio.sleep(0.01)
        task.cancel()

    asyncio.run(asyncio.wait_for(drive(), 10))
    assert server.records() == [1]
    assert "HttpEgress skipped the record with key a" in caplog.text


@pytest.mark.parametrize(
    "given,text",
    [
        ({"url": "ftp://h"}, "url is an address"),
        ({"url": "h:8080"}, "url is an address"),
        ({"url": None}, "url is an address"),
        ({"method": "GET"}, "method is POST, PUT or PATCH"),
        ({"batch": "no"}, "batch is true or false"),
        ({"max_in_flight": 0}, "max_in_flight"),
        ({"timeout": 0}, "timeout"),
        ({"headers": {"Bad name": "x"}}, "is not the name of an HTTP header"),
        ({"headers": {"X-Count": 3}}, "the value of X-Count is text, got a int"),
    ],
)
def test_wrong_settings_are_refused(given, text):
    with pytest.raises(ValueError, match=text):
        HttpEgress(**{"url": "http://h", **given})


@pytest.mark.parametrize(
    "value", ["s3cret\n", " s3cret", "s3cret\r\nX: 1", "s3cr\u00e9t"]
)
def test_a_refused_header_value_is_not_in_the_message(value):
    with pytest.raises(ValueError, match="the value of Authorization") as raised:
        HttpEgress("http://h", headers={"Authorization": value})
    assert "s3cr" not in str(raised.value)


def test_a_blueprint_names_the_sink_and_reads_the_header_from_the_environment(
    server, tmp_path, monkeypatch
):
    monkeypatch.setenv("SHOP_TOKEN", "Bearer s3cret")
    path = tmp_path / "shop.yaml"
    path.write_text(
        f"""
simulation: {{sim_id: Shop, factor: 0}}
arrivals:
  orders: {{dist: constant, value: 1, max_events: 3, spawn: pack}}
tasks:
  pack: {{service_time: 0.1, payload: {{n: 1}}}}
run: {{until: 5}}
egress:
  - type: Http
    envelope: false
    config:
      url: {server.url}
      headers: {{Authorization: "${{SHOP_TOKEN}}"}}
"""
    )
    SimulationContext.from_yaml(path).run()
    ((_, _, headers, body),) = server.requests
    assert headers["Authorization"] == "Bearer s3cret" and body == [{"n": 1}] * 3


def test_the_commands_do_not_log_the_address_of_each_request():
    from desflow.cli._common import setup_logging

    client = logging.getLogger("httpx")
    before = client.level
    client.setLevel(logging.NOTSET)
    try:
        setup_logging(logging.INFO)
        assert client.getEffectiveLevel() == logging.WARNING
    finally:
        client.setLevel(before)


def test_a_later_retry_after_makes_the_shared_wait_longer():
    from desflow.connectors.egress.http import _Pause

    pause = _Pause()
    pause.begin(None, False)
    first = pause.until
    pause.extend(30.0)
    assert pause.until > first + 20 and pause.asked
    later = pause.until
    pause.extend(1.0)
    assert pause.until == later


def test_an_array_has_the_bytes_of_its_records():
    """The array is encoded in one call. Its bytes are those of the records encoded one
    by one, also when a record is a model or cannot be encoded."""

    class Model:
        def model_dump(self, mode):
            return {"stream_type": "event", "key": "m", "value": {"n": 3}}

    plain = [
        {"stream_type": "event", "key": "a", "value": {"n": 1.5, "t": "é\n"}},
        {"stream_type": "telemetry", "path_id": "p", "value": None},
    ]
    sink = HttpEgress("http://127.0.0.1:1/")
    each = [orjson.dumps(record) for record in plain]
    assert sink._bodies(plain) == [(b"[" + b",".join(each) + b"]", 2)]

    bad = {"stream_type": "event", "key": "b", "value": {"n": 2**70}}
    mixed = [plain[0], bad, Model(), plain[1]]
    each.insert(1, orjson.dumps(Model().model_dump(mode="json")))
    assert sink._bodies(mixed) == [(b"[" + b",".join(each) + b"]", 3)]
    assert sink.lost_records == 1
    assert sink._bodies([]) == [] and sink._bodies([bad]) == []


@pytest.mark.parametrize("batch", [True, False])
def test_a_sink_that_is_stopped_does_not_wait_for_the_server(server, batch):
    """A request runs in a thread. The sink ends at once when it is cancelled, counts
    the records it was sending, and no thread keeps the process from ending."""
    server.delay = 3.0
    sink = HttpEgress(server.url, batch=batch, max_in_flight=2)
    egress_queue = queue.Queue()
    egress_queue.put([{"stream_type": "event", "value": {"n": n}} for n in range(4)])

    async def main():
        task = asyncio.create_task(sink.run(egress_queue))
        end = time.monotonic() + 10
        while server.running < (1 if batch else 2):
            assert not task.done() and time.monotonic() < end
            await asyncio.sleep(0.01)
        started = time.monotonic()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return time.monotonic() - started

    assert asyncio.run(main()) < 1.0
    assert sink.lost_records == 4
    assert sink.active_tasks == 0
    named = [t for t in threading.enumerate() if t.name == "desflow-connector"]
    assert all(thread.daemon for thread in named)


def _run_with_batches(sink, count, ready):
    """The sink with `count` batches of two records that wait, until `ready`."""
    egress_queue = queue.Queue()
    for n in range(count):
        records = [{"stream_type": "event", "value": {"n": 2 * n + k}} for k in (0, 1)]
        egress_queue.put(records)

    async def main():
        task = asyncio.create_task(sink.run(egress_queue))
        end = time.monotonic() + 10
        while not ready(egress_queue):
            assert not task.done() and time.monotonic() < end
            await asyncio.sleep(0.005)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(main())
    return egress_queue


def test_batches_that_wait_are_sent_in_order_by_one_thread(server, monkeypatch):
    calls = []
    original = http_module.run_in_daemon_thread

    async def counted(function, *args):
        calls.append(function)
        return await original(function, *args)

    monkeypatch.setattr(http_module, "run_in_daemon_thread", counted)
    sink = HttpEgress(server.url)
    _run_with_batches(
        sink, 30, lambda q: len(server.requests) == 30 and not sink.active_tasks
    )

    assert [len(body) for *_, body in server.requests] == [2] * 30
    assert server.records() == list(range(60))
    assert server.most == 1 and sink.lost_records == 0
    assert len(calls) == 1


def test_a_failure_among_batches_that_wait_keeps_the_order(server, caplog):
    """The third request is sent again, the records of the fifth are refused, and the
    batches after them still arrive."""
    server.answers = [(200,), (200,), (503,), (200,), (200,), (404,)]
    sink = HttpEgress(server.url)
    _run_with_batches(
        sink, 8, lambda q: len(server.requests) == 9 and not sink.active_tasks
    )

    firsts = [body[0]["value"]["n"] for *_, body in server.requests]
    assert firsts == [0, 2, 4, 4, 6, 8, 10, 12, 14]
    assert sink.lost_records == 2
    assert caplog.text.count("answered 503. Retrying") == 1
    assert "HttpEgress lost 2 records" in caplog.text


def test_a_stopped_sink_takes_no_more_of_the_batches_that_wait(server):
    server.answers = [(200,), (200,), (200, 0.5)]
    sink = HttpEgress(server.url)
    left = _run_with_batches(sink, 6, lambda q: len(server.requests) == 3)
    time.sleep(0.8)

    assert len(server.requests) == 3
    assert left.qsize() == 3 and sink.lost_records == 2
    assert sink.active_tasks == 0


def test_a_record_that_cannot_be_sent_is_counted_once_when_the_sink_stops():
    stream = http_module._Stream(3)
    sink = HttpEgress("http://127.0.0.1:9")
    batch = [{"key": "a", "value": object()}, {"key": "b", "value": 1}]

    assert sink._bodies(batch, stream)[0][1] == 1
    assert sink.lost_records == 1 and stream.stop() == 2
    sink._bodies(batch, stream)  # it still encodes when the sink stops
    assert sink.lost_records == 1
