"""The Server pages run the commands of docs/snippets/server/commands.sh.

One `desflow serve` of this checkout, on a port and a work folder of its own, answers
them. Each output block that follows a command on a page must be what the command
prints, with the run's id, the times and the ids of the schedules masked, because they
differ in every run. Each schedule file is added, and the settings page lists every
setting the server reads.
"""

import contextlib
import importlib
import json
import os
import random
import re
import runpy
import shutil
import socket
import subprocess
import sys
import textwrap
import time
import tomllib
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from desflow import SimulationContext

pytest.importorskip("nicegui")
pytestmark = pytest.mark.skipif(
    shutil.which("curl") is None or sys.platform == "win32",
    reason="the pages use curl in a POSIX shell",
)

ROOT = Path(__file__).resolve().parents[2]
PAGES = ROOT / "docs" / "server"
SNIPPETS = ROOT / "docs" / "snippets" / "server"
COMMANDS = (SNIPPETS / "commands.sh").read_text(encoding="utf-8")
SECTIONS = re.findall(r"\[start:([\w-]+)\]", COMMANDS)
# Those that install desflow, start a server in the terminal, or need Docker.
# scripts/smoke_image.py and tests/unit/server run what these start
NOT_RUN = {
    "install-uv",
    "install-pip",
    "serve",
    "serve-others",
    "serve-docs",
    "secret-key",
    "secret-store",
    "mcp-connect",
    "evaluate-connect",
    "serve-postgres",
    "serve-metrics",
    "grafana",
    "serve-with-workers",
    "worker",
    "docker-run",
    "docker-clean",
    "openenv-start",
    "openenv-play",
    "openenv-train",
    "compose-upgrade",
    "compose-back",
    "docker-copy",
    "docker-network",
    "compose-up",
    "docker-worker",
    "compose-backup",
    "compose-restore",
    "serve-upgrade",
}
BIN = Path(sys.executable).parent
# The rest of a command's block, then at most one line, then the block of its output.
# In a tab each line is indented.
OUTPUT = re.compile(
    r"\n(?:(?! *```).*\n)* *```\n\n(?:[^\n`]+\n\n)?"
    r" *```(?:text|json)\n(?P<output>(?:(?! *```).*\n)*) *```"
)
_MASKS = (
    (r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "RUN"),
    (r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|\+00:00)", "TIME"),
    (r'"sim_ts":[\d.]+', '"sim_ts":N'),
    # The server of the tests gets the same upload and run again in each test
    (r'"number":\d+', '"number":N'),
    (r'"known":(true|false)', '"known":BOOL'),
)


def _command(section):
    text = COMMANDS.split(f"# --8<-- [start:{section}]\n")[1]
    return text.split(f"# --8<-- [end:{section}]")[0]


def _masked(text):
    for pattern, mask in _MASKS:
        text = re.sub(pattern, mask, text)
    return text.strip()


def _shown(section):
    """The output block after the command on its page, or None when it has none."""
    # Server REST API is a generated page, so its source stands for it
    generated = ROOT / "scripts" / "reference_pages" / "server_api.py"
    tests = ROOT / "docs" / "test-your-systems"
    for page in [*sorted(PAGES.glob("*.md")), *sorted(tests.glob("*.md")), generated]:
        text = page.read_text(encoding="utf-8")
        _, found, after = text.partition(f'commands.sh:{section}"')
        if found:
            block = OUTPUT.match(after)
            return block and textwrap.dedent(block["output"])
    raise AssertionError(f"no page shows {section}")


def _free_port():
    """A free port outside the range from which the system gives ports to connections,
    so that no other program gets it before the server takes it."""
    for _ in range(100):
        port = random.randrange(20_000, 30_000)
        with socket.socket() as one, contextlib.suppress(OSError):
            one.bind(("127.0.0.1", port))
            return port
    raise AssertionError("none of 100 ports is free")


@pytest.fixture(scope="module")
def served(tmp_path_factory):
    """The address of a server, and the environment of its commands."""
    folder = tmp_path_factory.mktemp("server")
    port = _free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("DESFLOW_")}
    env |= {
        "DESFLOW_WORK_DIR": str(folder / "work"),
        "PATH": f"{BIN}{os.pathsep}{env['PATH']}",
    }
    log = folder / "serve.log"
    with log.open("w") as out:
        process = subprocess.Popen(
            [BIN / "desflow", "serve", "--port", str(port)],
            env=env,
            stdout=out,
            stderr=out,
        )
    address = f"http://127.0.0.1:{port}"
    try:
        end = time.monotonic() + 60
        while True:
            with contextlib.suppress(OSError):
                urllib.request.urlopen(f"{address}/api/v1/health", timeout=5).close()
                break
            assert process.poll() is None and time.monotonic() < end, log.read_text()
            time.sleep(0.2)
        yield address, env
    finally:
        process.terminate()
        process.wait(timeout=60)


@pytest.fixture
def run(served, tmp_path):
    """Runs a section of commands.sh in a folder, and gives what it prints."""
    address, env = served
    for name in ("run_shop.py", "score_agent.py"):
        text = (SNIPPETS / name).read_text(encoding="utf-8")
        text = text.replace("http://127.0.0.1:8090", address)
        (tmp_path / name).write_text(text, encoding="utf-8")

    def call(section, folder=tmp_path, **more):
        done = subprocess.run(
            ["bash", "-c", _command(section).replace("http://127.0.0.1:8090", address)],
            cwd=folder,
            env={**env, **more},
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert done.returncode == 0, done.stderr
        shown = _shown(section)
        if shown is not None:
            assert _masked(done.stdout) == _masked(shown)
        return done.stdout

    return call


@pytest.fixture
def ask(served):
    """Sends a request, and gives the answer's JSON."""

    def send(path, method="GET", body=None):
        request = urllib.request.Request(
            f"{served[0]}/api/v1{path}",
            method=method,
            data=None if body is None else body.encode(),
            headers={
                "Authorization": "Basic dXNlcjpwYXNzd29yZA==",
                "Content-Type": "application/json",
            },
        )
        with urllib.request.urlopen(request, timeout=30) as answer:
            return json.loads(answer.read() or b"null")

    return send


def _until(look, done):
    end = time.monotonic() + 30
    while True:
        found = look()
        if done(found):
            return found
        assert time.monotonic() < end, found
        time.sleep(0.1)


@pytest.fixture
def uploaded(run, ask):
    """The simulations of the pages, read by the server."""
    run("upload", SNIPPETS / "shop")
    assert '"parse_status"' in run("read")
    run("upload-several", SNIPPETS / "replay")
    run("upload-fault", SNIPPETS / "shop-fault")
    for name in ("shop", "replay", "shop-fault"):
        found = _until(
            lambda: ask(f"/sims/{name}"),
            lambda one: one["parse_status"] != "pending",
        )
        assert found["parse_status"] == "ok", found["parse_error"]


def _started(run, ask, section, folder):
    run_id = json.loads(run(section, folder))["run_id"]
    _until(lambda: ask(f"/runs/{run_id}"), lambda one: one["status"] == "running")
    return run_id


def test_first_run_starts_changes_and_stops_a_run(run, ask, uploaded, tmp_path):
    run_id = _started(run, ask, "start", tmp_path)
    run("change", RUN_ID=run_id)
    assert (
        ask(f"/runs/{run_id}")["live"]["values"]["Shop.resources.packers.current_cap"]
        == 4
    )
    run("stop", RUN_ID=run_id)
    ended = _until(lambda: ask(f"/runs/{run_id}"), lambda one: one["ended_at"])
    assert ended["status"] == "stopped"


def test_runs_page_starts_with_values_and_reads_a_run(run, ask, uploaded):
    run_id = _started(run, ask, "start-with-values", SNIPPETS)
    # The same request_key again gives the same run
    assert json.loads(run("start-with-values", SNIPPETS))["run_id"] == run_id
    values = ask(f"/runs/{run_id}")["live"]["values"]
    assert values["Shop.arrival.orders.rate"] == 0.8
    _until(lambda: ask(f"/runs/{run_id}")["live"]["telemetry"], bool)
    time.sleep(6)  # the history of a run comes every 5 seconds
    ask(f"/runs/{run_id}/stop", "POST")
    _until(lambda: ask(f"/runs/{run_id}"), lambda one: one["ended_at"])
    stream = run("follow", RUN_ID=run_id)
    assert "event: event" in stream and '"status":"stopped"' in stream
    run("log", RUN_ID=run_id)
    assert run("history", RUN_ID=run_id).startswith("path_id,sim_ts,value")


def test_the_script_runs_the_shop_and_prints_its_figures(run, uploaded):
    assert run("run-script").startswith("status: finished")


def test_the_replay_reads_the_file_beside_it(ask, uploaded):
    body = json.dumps({"simulation": "replay", "factor": 0, "until": 5})
    run_id = ask("/runs", "POST", body)["run_id"]
    ended = _until(lambda: ask(f"/runs/{run_id}"), lambda one: one["ended_at"])
    assert ended["status"] == "finished", ended["error"]
    records = ask(f"/runs/{run_id}/records?types=event")
    assert [one["data"]["key"] for one in records] == ["A1", "A2", "A3"]


def _parsed(ask, name):
    """The simulation after the server has read it."""
    found = _until(
        lambda: ask(f"/sims/{name}"), lambda one: one["parse_status"] != "pending"
    )
    assert found["parse_status"] == "ok", found["parse_error"]
    return found


def _upload(served, ask, section, folder, name, change):
    """Uploads a folder as the page does, with the main file of the other form and a
    name of its own, and waits until the server has read it."""
    address, env = served
    command = _command(section).replace("http://127.0.0.1:8090", address)
    assert change[0] in command
    command = re.sub(r"/sims/\S+", f"/sims/{name}", command.replace(*change))
    subprocess.run(["bash", "-c", command], cwd=folder, env=env, check=True, timeout=60)
    _parsed(ask, name)


def test_the_shops_in_the_other_form_are_read_and_run(served, ask, tmp_path):
    """Each `main.py` of a Builder and a Low-level tab, and the other two forms of the
    replay."""
    to_builder = ("main.yaml", "main.py")
    shops = {"upload": "shop-builder", "upload-fault": "shop-fault-builder"}
    for section, builder in shops.items():
        for folder in (builder, builder.replace("builder", "low-level")):
            _upload(served, ask, section, SNIPPETS / folder, folder, to_builder)
    shutil.copytree(SNIPPETS / "replay" / "data", tmp_path / "data")
    shutil.copy(SNIPPETS / "replay-yaml" / "main.yaml", tmp_path)
    shutil.copy(SNIPPETS / "replay-low-level" / "main.py", tmp_path)
    for replay, change in (
        ("replay-yaml", to_builder[::-1]),
        ("replay-low-level", ("main.py", "main.py")),
    ):
        _upload(served, ask, "upload-several", tmp_path, replay, change)
        body = json.dumps({"simulation": replay, "factor": 0, "until": 5})
        run_id = ask("/runs", "POST", body)["run_id"]
        ended = _until(lambda: ask(f"/runs/{run_id}"), lambda one: one["ended_at"])
        assert ended["status"] == "finished", ended["error"]
        records = ask(f"/runs/{run_id}/records?types=event")
        assert [one["data"]["key"] for one in records] == ["A1", "A2", "A3"]


def test_the_builder_file_keeps_the_blocks_of_its_blueprint(run, ask, tmp_path):
    """`main.py` loads slow_orders.yaml, and an agent can be tested on it."""
    shutil.copy(SNIPPETS / "slow-orders-builder" / "main.py", tmp_path)
    shutil.copy(ROOT / "docs/snippets/yaml/slow_orders.yaml", tmp_path)
    run("upload-slow-orders-builder", tmp_path)
    _parsed(ask, "slow-orders")
    started = json.loads(run("evaluate"))
    assert started["evaluation_id"]
    ask(f"/runs/{started['evaluation_id']}/stop", "POST")


@pytest.mark.parametrize("name", ["secret_password", "secret_password_low_level"])
def test_a_python_file_reads_the_secret_from_its_variable(monkeypatch, name):
    monkeypatch.setenv("SHOP_DB_PASSWORD", "a-password")
    names = runpy.run_path(str(SNIPPETS / f"{name}.py"))
    assert isinstance(names["app"], SimulationContext)


def test_every_schedule_of_the_page_is_accepted(run, ask, uploaded):
    run("schedule", SNIPPETS)
    run("schedule-off")
    assert not ask("/schedules/1")["enabled"]
    for path in sorted((SNIPPETS / "schedules").glob("*.json")):
        if path.stem != "nightly-dataset":
            text = path.read_text(encoding="utf-8")
            assert ask("/schedules", "POST", text)["next_run_at"], path.name
    page = (PAGES / "schedules.md").read_text(encoding="utf-8")
    missing = [
        path.name
        for path in (SNIPPETS / "schedules").glob("*.json")
        if f"schedules/{path.name}" not in page
    ]
    assert missing == []


def test_a_secret_is_added_and_deleted(run, ask, uploaded):
    run("secret", SNIPPETS)
    (found,) = ask("/secrets")["secrets"]
    assert (found["name"], found["simulations"]) == ("SHOP_DB_PASSWORD", ["shop"])
    run("secret-delete")
    assert ask("/secrets")["secrets"] == []


def test_the_store_of_the_page_reads_the_files_of_a_simulation(tmp_path, monkeypatch):
    from desflow.server import SecretRequest

    (tmp_path / "shop").mkdir()
    (tmp_path / "shop" / "SHOP_DB_PASSWORD").write_text("a-password\n")
    (tmp_path / "shop" / "..data").mkdir()  # Kubernetes adds one
    monkeypatch.setenv("SECRETS_FOLDER", str(tmp_path))
    monkeypatch.syspath_prepend(SNIPPETS)
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    store = importlib.import_module("folder_secrets").FolderSecrets()
    assert store.read(SecretRequest("shop")) == {"SHOP_DB_PASSWORD": "a-password"}
    assert store.read(SecretRequest("other")) == {}


def test_an_agent_is_scored_by_the_program_of_the_page(run, ask):
    run("upload-slow-orders", ROOT / "docs/snippets/yaml")
    _until(
        lambda: ask("/sims/slow-orders"), lambda one: one["parse_status"] != "pending"
    )
    run("score-agent")
    started = json.loads(run("evaluate"))
    assert "default password" in started["warning"]
    found = json.loads(run("evaluation", EVALUATION_ID=started["evaluation_id"]))
    assert found["fault"] == "slow_packing" and found["history"] == []
    ask(f"/runs/{started['evaluation_id']}/stop", "POST")


def test_clean_and_health(run, uploaded):
    run("clean-dry-run")
    run("clean")
    run("health")


def test_every_command_of_the_terminal_page_runs(served, tmp_path):
    address, env = served
    text = (SNIPPETS / "remote.sh").read_text(encoding="utf-8")
    page = (PAGES / "from-a-terminal.md").read_text(encoding="utf-8")
    sections = re.findall(r"\[start:([\w-]+)\]\n(.*?)# --8<-- \[end", text, re.S)
    assert [name for name, _ in sections if f'remote.sh:{name}"' not in page] == []
    shutil.copytree(SNIPPETS / "shop", tmp_path / "shop")
    (tmp_path / "password.txt").write_text("a-long-password\n")
    env = {**env, "DESFLOW_URL": address}
    model = str(ROOT / "docs/snippets/yaml/slow_orders.yaml")
    outputs = {}

    def call(name, commands):
        done = subprocess.run(
            ["bash", "-c", f'set -e\n{commands}\necho "RUN_ID=$RUN_ID"'],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert done.returncode == 0, f"{name}: {done.stderr}"
        printed, _, run_id = done.stdout.rpartition("RUN_ID=")
        env["RUN_ID"] = run_id.strip()
        outputs[name] = printed

    # The simulations of the pages on schedules and on testing an agent
    for name in ("shop-night", "slow-orders"):
        call(name, f"desflow remote sim push {model} --name {name}")
    for name, commands in sections:
        if name == "connect":  # it names a server that is not there
            continue
        call(name, commands.replace("http://127.0.0.1:8090", address))
        if name == "run-live":
            look = "desflow remote run telemetry $RUN_ID --json"
            _until(lambda: call(name, look) or outputs[name], lambda out: "wait" in out)
        if name == "evaluation":
            env["EVALUATION_ID"] = outputs[name].split()[1]
    assert "finished at 28800 s" in outputs["run-wait"]
    assert "current_cap: 2 to 4" in outputs["set"] and "busy hour" in outputs["set"]
    assert '"status": "stopped"' in outputs["follow"].splitlines()[-1]
    assert (tmp_path / "wait.csv").read_text().startswith("path_id,sim_ts,value")
    assert "slow_packing" in outputs["evaluation-show"]
    # The table that the page shows after `sim push`
    shown = page.split("PARAMETER  ")[1].split("```")[0]
    assert shown.strip() in outputs["push"]


def test_the_terminal_tabs_of_first_run(served, ask, tmp_path):
    address, env = served
    text = (SNIPPETS / "first-run.sh").read_text(encoding="utf-8")
    commands = re.findall(r"\[start:[\w-]+\]\n(.*?)# --8<-- \[end", text, re.S)
    commands.insert(2, "sleep 3\n")  # the reader looks at the run first
    shutil.copy(SNIPPETS / "shop" / "main.yaml", tmp_path)
    done = subprocess.run(
        ["bash", "-c", "set -e\n" + "".join(commands) + 'echo "RUN_ID=$RUN_ID"'],
        cwd=tmp_path,
        env={**env, "DESFLOW_URL": address},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    assert "current_cap: 2 to 4" in done.stdout
    run_id = done.stdout.rpartition("RUN_ID=")[2].strip()
    ended = _until(lambda: ask(f"/runs/{run_id}"), lambda one: one["ended_at"])
    assert ended["status"] == "stopped"


def test_every_command_is_on_a_page_and_run():
    source = Path(__file__).read_text(encoding="utf-8")
    called = set(re.findall(r'(?:\brun\(|_started\(run, ask, )"([\w-]+)"', source))
    not_run = [name for name in SECTIONS if name not in NOT_RUN | called]
    assert not_run == []
    # A page that no longer matches the pattern of OUTPUT would not be compared
    assert [name for name in SECTIONS if _shown(name) is not None] == [
        "upload",
        "start",
        "change",
        "stop",
        "upload-several",
        "run-script",
        "health",
        "score-agent",
        # Shown, and not compared here: it needs the packages of examples/openenv
        "openenv-play",
        "openenv-train",
    ]


def test_the_image_on_the_pages_is_the_one_of_this_version():
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    behind = {}
    for path in [*SNIPPETS.rglob("*"), *PAGES.glob("*.md")]:
        if path.is_file() and path.suffix != ".pyc":
            text = path.read_text(encoding="utf-8")
            tags = set(re.findall(r"ghcr\.io/jaehyeon-kim/desflow:([\w.-]+)", text))
            # NEW and OLD stand for the version the reader puts there
            if tags - {version, "NEW", "OLD"}:
                behind[path.name] = tags
    assert behind == {}


def test_the_compose_file_sets_only_settings_that_exist():
    from desflow.server.config import SETTINGS

    text = (SNIPPETS / "compose.yaml").read_text(encoding="utf-8")
    assert set(re.findall(r"^\s+(DESFLOW_\w+):", text, re.M)) <= set(SETTINGS)


def test_settings_page_lists_every_setting():
    from desflow.server.config import SETTINGS

    page = (PAGES / "settings.md").read_text(encoding="utf-8")
    assert [name for name in SETTINGS if f"`{name}`" not in page] == []


def test_reference_page_lists_every_server_metric():
    """The Compatibility Policy keeps the names of this page."""
    source = (ROOT / "src/desflow/server/metrics.py").read_text(encoding="utf-8")
    names = set(re.findall(r'"(desflow\.[a-z_]+(?:\.[a-z_]+)*)"', source))
    assert len(names) == 7
    page = (ROOT / "docs/server/backup-upgrade-monitoring.md").read_text(
        encoding="utf-8"
    )
    metrics = page.split("\n### Server Metrics\n", 1)[1].split("\n## ", 1)[0]
    assert set(re.findall(r"^\| `(desflow\.[a-z_.]+)` \|", metrics, re.M)) == names
