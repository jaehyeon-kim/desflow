"""`desflow remote` against a server at a port, as a terminal and a script use it."""

import json
import re
import socket
import subprocess
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

pytest.importorskip("nicegui")

import httpx  # noqa: E402
import typer  # noqa: E402
from typer.testing import CliRunner  # noqa: E402

from desflow.cli import _client, app  # noqa: E402
from desflow.cli.remote import ENDED  # noqa: E402
from desflow.server import domain, schemas  # noqa: E402
from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.kept_secrets import new_key  # noqa: E402

from server_caller import CAPACITY, PACKERS, Caller, at_a_port  # noqa: E402

RATE = "Shop.arrival.orders.rate"


@pytest.fixture
def address(server_env, monkeypatch):
    for name in ("DESFLOW_USER", "DESFLOW_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    # Only a SQLite server makes a key by itself
    server_env["DESFLOW_SECRET_KEYS"] = new_key()
    with at_a_port(create_app(read_settings(server_env))) as found:
        monkeypatch.setenv("DESFLOW_URL", found)
        yield found


@pytest.fixture
def api(address):
    with httpx.Client(base_url=address) as web:
        yield Caller(web)


# Windows allows no double quote in the name of a file
TABLE = "a 'b' é.csv" if sys.platform == "win32" else 'a "b" é.csv'


def remote(*words, code=0, typed=None):
    found = CliRunner().invoke(app, ["remote", *words], input=typed)
    assert found.exit_code == code, found.output
    return found


def read(*words):
    return json.loads(remote(*words, "--json").stdout)


@pytest.fixture
def shop(tmp_path):
    folder = tmp_path / "shop"
    (folder / "data").mkdir(parents=True)
    # Bytes, because Windows writes another line ending in a text file
    (folder / "main.yaml").write_bytes(PACKERS.encode())
    (folder / "data" / TABLE).write_bytes(b"a\n1\n")
    (folder / ".env").write_text("SECRET=1")
    (folder / "__pycache__").mkdir()
    (folder / "__pycache__" / "x.py").write_text("")
    return folder


def test_a_simulation_is_uploaded_run_and_deleted(address, shop):
    assert "There is no simulation." in remote("sim", "list").stdout
    assert "shop: version 1 (" in remote("sim", "push", str(shop)).stdout
    assert re.search(r"shop +1 +ok", remote("sim", "list").stdout)
    found = read("sim", "show", "shop")
    assert set(found["files"]) == {"main.yaml", f"data/{TABLE}"}
    assert CAPACITY in remote("sim", "show", "shop").stdout
    assert remote("sim", "show", "shop", "--file", "main.yaml").stdout == PACKERS
    assert remote("sim", "show", "shop", "--file", f"data/{TABLE}").stdout == "a\n1\n"
    assert "packers" in remote("sim", "show", "shop", "--graph").stdout
    assert read("sim", "show", "shop", "--graph")["graph"]["nodes"]

    words = ("--until", "10 min", "--set", f"{CAPACITY}=3", "--seed", "5")
    done = remote("run", "start", "shop", *words, "--reason", "A test", "--wait")
    run, ended = done.stdout.splitlines()
    assert ended.startswith("finished at ")
    shown = read("run", "show", run)
    assert (shown["params"], shown["until"], shown["seed"]) == ({CAPACITY: 3}, 600, 5)
    assert shown["reason"] == "A test"
    assert "shop, run 1: finished" in remote("run", "show", run).stdout
    assert run in remote("run", "list", "--sim", "shop", "--status", "finished").stdout
    assert "There is no run." in remote("run", "list", "--status", "failed").stdout
    assert "A test" in remote("run", "show", run, "--changes").stdout
    assert "READING" in remote("run", "show", run, "--graph").stdout
    ways = remote("run", "show", run, "--movements").stdout
    assert re.search(r"orders-1 .* finished +order", ways) and "TASKS" in ways
    remote("run", "show", run, "--movements", "--graph", code=2)
    assert "tasks.order.finished" in remote("run", "telemetry", run).stdout
    name = "Shop.stats.tasks.order.finished"
    points = remote(
        "run", "telemetry", run, "--path", name, "--csv"
    ).stdout.splitlines()
    assert len(points) > 2 and all(name in line for line in points[1:])
    remote("run", "log", run, "--tail", "5")

    assert remote("sim", "delete", "shop", typed="n\n", code=1)
    assert "Deleted shop." in remote("sim", "delete", "shop", "--yes").stdout
    assert "deleted" in remote("sim", "list", "--deleted").stdout


def test_a_run_is_changed_followed_and_stopped(api):
    paced = PACKERS.replace("  factor: 0\n", "  factor: 0.02\n")
    api.upload("shop", {"main.yaml": paced.encode()})
    run = remote("run", "start", "shop", "--until", "100000").stdout.strip()
    api.until(run, "running")
    values = (f"{CAPACITY}=2", f"{RATE}=2e-2")
    changed = remote("run", "set", run, *values, "--reason", "Busy").stdout
    assert f"{CAPACITY}: 3 to 2" in changed and f"{RATE}: " in changed
    listed = remote("run", "show", run, "--changes").stdout
    assert "Busy" in listed and "0.02" in listed
    # The first readings come a moment after the start
    Caller.wait(
        lambda: remote("run", "show", run).stdout, lambda shown: "Busiest" in shown
    )
    # One refused value of two does not stop the other
    refused = remote("run", "set", run, f"{CAPACITY}=many", code=1)
    assert "takes a whole number" in refused.stderr

    # A process of its own, because two commands of one process share its output
    command = [
        "-c",
        "from desflow.cli import app; app()",
        "remote",
        "run",
        "records",
        run,
    ]
    with subprocess.Popen(
        [sys.executable, *command, "--follow"], stdout=subprocess.PIPE, text=True
    ) as following:
        kinds = []
        for line in following.stdout:
            kinds.append(json.loads(line)["type"])
            if kinds.count("event") == 3 and kinds[-1] == "event":
                assert "stopping" in remote("run", "stop", run).stdout
    assert kinds[-1] == "status" and following.returncode == 0

    records = remote("run", "records", run, "--types", "event", "--limit", "3").stdout
    assert [json.loads(one)["type"] for one in records.splitlines()] == ["event"] * 3
    assert len(read("run", "records", run, "--limit", "4")) == 4
    assert "," in remote("run", "records", run, "--csv").stdout.splitlines()[0]
    remote("run", "records", run, "--csv", "--follow", code=2)
    remote("run", "records", run, "--csv", "--json", code=2)
    remote("run", "telemetry", run, "--csv", "--json", code=2)
    assert "already ended" in remote("run", "stop", run, code=1).stderr


def test_a_run_that_fails_ends_the_command_with_1(api, shop):
    code = "from desflow import SimulationContext\napp = SimulationContext('S', factor=0)\n"
    code += "@app.add_process\ndef work(context):\n    yield context.env.timeout(1)\n"
    code += "    raise RuntimeError('no more paper')\n"
    api.upload("broken", {"main.py": code.encode()})
    failed = remote("run", "start", "broken", "--until", "10", "--wait", code=1)
    assert "no more paper" in failed.stderr

    (shop / "main.yaml").write_text(PACKERS.replace("resources:", "resorces:"))
    assert "resorces" in remote("sim", "push", str(shop), code=1).stderr
    single = shop / "main.yaml"
    single.write_text(PACKERS)
    assert (
        "other: version 1"
        in remote("sim", "push", str(single), "--name", "other").stdout
    )


def test_schedules(api, packers):
    api.upload("shop", packers)
    assert "There is no schedule." in remote("schedule", "list").stdout
    words = ("--timezone", "Australia/Sydney", "--set", f"{CAPACITY}=3")
    more = ("--until", "8h", "--overlap", "allow", "--catchup", "none", "--disabled")
    made = remote("schedule", "create", "morning", "shop", "0 6 * * *", *words, *more)
    assert "off" in made.stdout
    found = read("schedule", "show", "1")
    assert (found["until"], found["params"]) == (28800, {CAPACITY: 3})
    assert (found["overlap"], found["catchup"], found["enabled"]) == (
        *("allow", "none"),
        False,
    )
    remote("schedule", "change", "1", "--on", "--cron", "0 7 * * *")
    found = read("schedule", "show", "1")
    assert (found["cron"], found["enabled"]) == ("0 7 * * *", True)
    assert found["params"] == {CAPACITY: 3}
    assert "UTC" in remote("schedule", "list").stdout
    assert "at least one field" in remote("schedule", "change", "1", code=2).stderr
    remote("schedule", "delete", "1", typed="y\n")
    assert read("schedule", "list") == []


def test_secrets_are_read_from_standard_input_and_never_printed(api):
    value = "a-long-password"
    words = ("secret", "set", "DB_PASSWORD", "--sim", "shop", "--sim", "bakery")
    saved = remote(*words, typed=f"{value}\n")
    assert "Saved DB_PASSWORD for bakery, shop." in saved.stdout
    listed = remote("secret", "list")
    assert "bakery, shop" in listed.stdout
    assert value not in saved.output + listed.output
    remote("secret", "set", "DB_PASSWORD", "--sim", "shop", "--keep")
    [one] = read("secret", "list")["secrets"]
    assert one["simulations"] == ["shop"]
    assert "the value is empty" in remote(*words, typed="", code=2).stderr
    short = remote("secret", "set", "PIN", "--sim", "shop", typed="123")
    assert "too short" in short.stderr
    remote("secret", "delete", "DB_PASSWORD", "--yes")
    remote("secret", "delete", "PIN", "--yes")
    assert "There is no secret." in remote("secret", "list").stdout


def test_evaluations(api):
    block = f"""
pattern:
  description: Orders wait for a packer.
  adjustable: {{{CAPACITY}: {{min: 1, max: 9}}}}
evaluation:
  task: Find the fault.
  faults: {{slow: {{at: 100, steps: [{{path: {RATE}, value: 0.5}}]}}}}
"""
    found = api("PUT", "/sims/shop", files=[("files", ("main.yaml", PACKERS + block))])
    assert found.status_code == 202
    detail = Caller.wait(
        lambda: read("sim", "show", "shop"),
        lambda sim: sim["parse_status"] != "pending",
    )
    if detail["parse_status"] == "error":
        pytest.fail(detail["parse_error"])
    started = remote("evaluation", "start", "shop", "--seed", "1").stdout
    [identity] = re.findall(r"Evaluation +(\S+)", started)
    assert re.search(r"Address +http://127.0.0.1:\d+/evaluations/", started)
    assert re.search(r"Token +\S{20}", started)
    assert identity in remote("evaluation", "list", "--sim", "shop").stdout
    shown = remote("evaluation", "show", identity).stdout
    assert "The agent has made no call." in shown and "Find the fault." in shown


def test_status_and_the_login(address, monkeypatch):
    assert re.search(r"Scheduler +ok", remote("status").stdout)
    assert read("status")["db"] == "ok"
    monkeypatch.setenv("DESFLOW_PASSWORD", "wrong")
    assert "refuses the login" in remote("sim", "list", code=1).stderr
    assert "refuses the login" in remote("status", code=1).stderr
    assert "refuses the login" in remote("status", "--json", code=1).stderr
    assert "wrong" not in remote("sim", "list", code=1).output


def test_no_server_is_the_exit_code_2(monkeypatch):
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    nobody = f"http://127.0.0.1:{port}"
    assert (
        f"no server answers at {nobody}"
        in remote("sim", "list", "--url", nobody, code=2).stderr
    )
    for url in ("localhost:8090", "ftp://a", "http://a:b@localhost", "http://"):
        found = remote("sim", "list", "--url", url, code=2)
        assert "address of the server" in found.stderr


@contextmanager
def answering(status, body=b"", **headers):
    """A web server that gives one answer to every request, and the paths it was asked."""
    seen = []

    class Answers(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.path)
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name.replace("_", "-"), value)
            self.end_headers()
            self.wfile.write(body)

        do_POST = do_GET

        def log_message(self, *args):
            pass

    web = HTTPServer(("127.0.0.1", 0), Answers)
    thread = threading.Thread(target=web.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{web.server_port}", seen
    finally:
        web.shutdown()
        thread.join()
        web.server_close()


def test_the_login_does_not_follow_a_redirect():
    with answering(302, Location="/elsewhere") as (url, seen):
        assert (
            "not a desflow server" in remote("sim", "list", "--url", url, code=2).stderr
        )
    assert len(seen) == 1


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        ((200, b"<html></html>"), "its answer is not JSON"),
        ((200, b"{}", "50"), "no server answers"),
        ((500, b"Internal Server Error"), "with the status 500"),
        ((404, b"<html></html>"), "a name in the command"),
    ],
)
def test_an_answer_that_no_desflow_server_gives(answer, message):
    status, body, *length = answer
    headers = {"Content_Length": length[0]} if length else {}
    with answering(status, body, **headers) as (url, _):
        assert message in remote("sim", "list", "--url", url, code=2).stderr


def test_the_end_of_a_server_is_not_the_end_of_a_run():
    """The stream ends well, and the run it belongs to goes on."""
    both = b'{"status": "running"}'
    with answering(200, both) as (url, seen):
        found = remote("run", "records", "a", "--follow", "--url", url, code=2)
    assert "before the run ended" in found.stderr
    assert [path.rpartition("/")[2] for path in seen] == ["stream", "a"]


def test_a_number_that_json_does_not_hold():
    found = remote("run", "start", "a", "--factor", "nan", code=2)
    assert "not finite" in found.stderr


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ("3", 3),
        ("0.5", 0.5),
        ("1e-3", 0.001),
        ("null", None),
        (".inf", None),
        ("true", True),
        ("fast", "fast"),
        ("e", "e"),
        ("'3'", "3"),
        ("{a: 1, b: [2]}", {"a": 1, "b": [2]}),
    ],
)
def test_a_value_is_read_as_yaml(text, value):
    [found] = _client.read_values([f"A.b={text}"]).values()
    assert found == value and type(found) is type(value)


@pytest.mark.parametrize("text", ["A.b", "=3", "A.b=[", "A.b=.nan"])
def test_a_value_that_cannot_be_read(text):
    with pytest.raises(typer.BadParameter):
        _client.read_values([text])


def test_the_files_left_out_are_those_of_the_server(tmp_path):
    names = ("main.yaml", "a.pyc", "b/.c/d", "b/__pycache__/e", "b/f.py", ".g", "h.PYC")
    for name in names:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text("")
    kept = {name for name in names if not domain.ignored_file(name)}
    assert set(_client.read_model(tmp_path)) == kept
    assert ENDED == domain.ENDED


# The routes that `desflow remote` does not call, and why
LEFT_OUT = {
    "POST /sims/examples/packers": "only the first page of the server offers it",
}


def commands(group, words=()):
    for name, one in group.commands.items():
        if hasattr(one, "commands"):
            yield from commands(one, (*words, name))
        else:
            yield (*words, name), one


def test_every_route_has_a_command(server_env, monkeypatch):
    """Runs every command with an answer that stops it at its first request, and with
    each option that chooses another route."""
    asked = set()

    def ask(self, method, path, *args, **given):
        asked.add((method, path))
        raise typer.Exit(9)

    monkeypatch.setattr(_client.Client, "_open", ask)
    values = {"cron": "* * * * *", "schedule": "1", "values": "a=1", "folder": __file__}
    group = typer.main.get_command(app).commands["remote"]
    for words, command in commands(group):
        given = [
            values.get(one.name, "x")
            for one in command.params
            if one.param_type_name == "argument"
        ]
        extra = {"set": ["--sim", "a", "--keep"] if words[0] == "secret" else []}
        extra.update(delete=["--yes"], change=["--on"])
        choices = {
            ("sim", "show"): ["--graph", "--file=x"],
            ("run", "show"): ["--graph", "--changes", "--movements"],
            ("run", "records"): ["--follow"],
        }
        turns = choices.get(words, [])
        for turn in ([], *([one] for one in turns)):
            remote(*words, *given, *extra.get(words[-1], []), *turn, code=9)

    api = create_app(read_settings(server_env)).openapi()["paths"]
    routes = {
        f"{method.upper()} {path.removeprefix('/api/v1')}"
        for path, methods in api.items()
        for method in methods
    }

    def calls(route):
        method, path = route.split(" ")
        pattern = re.sub(r"\{[^}]*\}", "[^/]+", path)
        return any(m == method and re.fullmatch(pattern, p) for m, p in asked)

    # `sim push` asks for the simulation after its upload, and so do `run start --wait` and
    # `sim show`
    assert {route for route in routes if not calls(route)} == set(LEFT_OUT)


@pytest.mark.parametrize(
    ("words", "request_model"),
    [
        (("run", "start"), schemas.RunRequest),
        (("schedule", "create"), schemas.ScheduleRequest),
        (("schedule", "change"), schemas.ScheduleChange),
        (("evaluation", "start"), schemas.EvaluationRequest),
    ],
)
def test_every_field_of_a_request_has_an_option(words, request_model):
    group = typer.main.get_command(app).commands["remote"]
    for word in words:
        group = group.commands[word]
    names = {one.name for one in group.params}
    called = {"simulation": "sim", "params": "values", "timezone": "zone"}
    if words == ("run", "start"):
        called["simulation"] = "name"
    if words == ("schedule", "create"):
        called["enabled"] = "disabled"
    fields = {called.get(name, name) for name in request_model.model_fields}
    # The server takes the actor from the login
    assert fields - {"actor"} <= names
