"""The browser pages, used by NiceGUI's simulated user, which has no browser."""

import ast
import asyncio
import contextlib
import re
import sys
import time
from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("nicegui")

import httpx2  # noqa: E402
from nicegui import ui  # noqa: E402
from nicegui.elements.upload_files import SmallFileUpload  # noqa: E402
from nicegui.storage import Storage  # noqa: E402
from nicegui.testing import User as NiceGUIUser  # noqa: E402
from nicegui.testing.general import nicegui_reset_globals  # noqa: E402

import desflow.server  # noqa: E402
from desflow.server import evaluations, schemas, services, views  # noqa: E402
from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.kept_secrets import new_key  # noqa: E402

from server_caller import CAPACITY, LOGIN, ROOT  # noqa: E402

READINGS = "Readings to draw"
SERVER = Path(desflow.server.__file__).parent


class User(NiceGUIUser):
    """NiceGUI's user looks three times in 0.3 seconds, and a busy computer needs longer
    to fill a page."""

    async def should_see(self, target=None, *, retries=100, **filters):  # type: ignore[override]
        await super().should_see(target, retries=retries, **filters)


@pytest.fixture
def pages(work_dir, server_env, monkeypatch):
    """Starts a server with its pages; use it in an `async with`, which gives a
    function that makes a browser, and the server."""

    @contextlib.asynccontextmanager
    async def start(**env):
        env = {**server_env, "DESFLOW_AUTH": "none", **env}
        monkeypatch.setenv("NICEGUI_USER_SIMULATION", "true")
        # add_ui sets it for the whole process
        monkeypatch.setenv("NICEGUI_STORAGE_PATH", str(work_dir))
        # NiceGUI's reset forgets the modules that hold pages, with their parents
        modules = {k: v for k, v in sys.modules.items() if k.startswith("desflow")}
        try:
            with nicegui_reset_globals():
                from desflow.server.ui import add_ui

                app = create_app(read_settings(env))
                add_ui(app)
                # NiceGUI read the path when an earlier test imported it
                monkeypatch.setattr(Storage, "path", work_dir / "ui")
                clients = []

                def browser():
                    transport = httpx2.ASGITransport(app)
                    client = httpx2.AsyncClient(
                        transport=transport, base_url="http://localhost"
                    )
                    clients.append(client)
                    return User(client)

                async with app.router.lifespan_context(app):
                    yield browser, app.state.server
                    for client in clients:
                        await client.aclose()
        finally:
            sys.modules.update(modules)

    return start


async def wait(look, good=bool, seconds=30):
    end = time.monotonic() + seconds
    while True:
        found = look()
        if asyncio.iscoroutine(found):
            found = await found
        if good(found):
            return found
        assert time.monotonic() < end, f"still {found}"
        await asyncio.sleep(0.05)


async def upload(server, name, files):
    done = await services.upload_simulation(server, name, files)
    await wait(
        lambda: views.get_simulation(server, name, done.version),
        lambda sim: sim.parse_status != "pending",
    )


def elements(user, kind):
    try:
        return user.find(kind).elements
    except AssertionError:
        return set()


def rows(user, column):
    """The rows of the table that has this column."""
    for table in elements(user, ui.table):
        if any(one["name"] == column for one in table.columns):
            return table.rows
    return []


def box(user, label):
    """The input with this label, or with this mark."""
    for element in elements(user, ui.input) | elements(user, ui.number):
        if element.props.get("label") == label or label in element._markers:
            return element
    raise AssertionError(f"no input {label}")


def press(user, text):
    """Clicks the button with exactly this text."""
    (button,) = [one for one in elements(user, ui.button) if one.text == text]
    (listener,) = [
        one for one in button._event_listeners.values() if one.type == "click"
    ]
    button._handle_event({"listener_id": listener.id, "args": {}})


def choose(user, node):
    """Selects a part of the model, or None for none, in the graph."""
    return tell(user, "choose", node)


def tell(user, event, args=None):
    """Sends an event of the graph, as its JavaScript does, and gives the graph."""
    (graph,) = [one for one in elements(user, ui.element) if "nodes" in one.props]
    (listener,) = [one for one in graph._event_listeners.values() if one.type == event]
    graph._handle_event({"listener_id": listener.id, "args": args})
    return graph


async def started(user):
    """The run whose page the user was sent to."""
    path = await wait(lambda: user.back_history[-1], lambda p: p.startswith("/runs/"))
    return path.removeprefix("/runs/")


@pytest.mark.asyncio
async def test_pages_need_the_login(pages):
    async with pages(DESFLOW_AUTH="basic") as (browser, server):
        user = browser()
        for path in ("/", "/runs", "/sims/packers", "/runs/none"):
            await user.open(path)
            await user.should_see("User name")

        box(user, "User name").value = LOGIN[0]
        box(user, "Password").value = "wrong"
        user.find("Log in").click()
        # The answer to a wrong login waits a moment
        await user.should_see("The user name or the password is wrong", retries=20)
        box(user, "Password").value = LOGIN[1]
        user.find("Log in").click()
        await user.should_see("Not found")  # the page it was sent to the login from

        user.find("Log out").click()
        await user.should_see("User name")
        await user.open("/")
        await user.should_see("User name")


@pytest.mark.asyncio
async def test_a_proxy_can_send_the_login_with_each_request(pages):
    async with pages(DESFLOW_AUTH="basic") as (browser, _):
        user = browser()
        user.http_client.auth = LOGIN
        await user.open("/")
        await user.should_see("Add your first simulation")
        # The proxy logs people out, so the page has no button for it
        await user.should_not_see("Log out")
        sent = await user.http_client.get("/login?back=/runs", follow_redirects=False)
        assert sent.headers["location"] == "/runs"

        other = browser()
        other.http_client.auth = (LOGIN[0], "wrong")
        await other.open("/")
        await other.should_see("User name")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "back",
    [
        "https://example.com",
        "//example.com",
        "/\\example.com",
        "/%09/example.com",
        "runs",
    ],
)
async def test_the_login_sends_nobody_to_another_server(pages, back):
    async with pages(DESFLOW_AUTH="basic") as (browser, _):
        user = browser()
        await user.open(f"/login?back={back}")
        box(user, "User name").value = LOGIN[0]
        box(user, "Password").value = LOGIN[1]
        user.find("Log in").click()
        await user.should_see("Add your first simulation")
        assert user.back_history[-1] == "/"


@pytest.mark.asyncio
async def test_the_login_leads_back_to_the_same_version(pages, packers):
    async with pages(DESFLOW_AUTH="basic") as (browser, server):
        await upload(server, "packers", packers)
        old = (await views.get_simulation(server, "packers")).version
        await upload(server, "packers", {**packers, "notes.py": b"# new"})
        user = browser()
        await user.open(f"/sims/packers?version={old}")
        box(user, "User name").value = LOGIN[0]
        box(user, "Password").value = LOGIN[1]
        user.find("Log in").click()
        await user.should_see("Start a run", retries=100)
        await user.should_see("You are looking at version 1. The current version is 2")


@pytest.mark.asyncio
async def test_a_logout_ends_the_other_open_pages(pages):
    async with pages(DESFLOW_AUTH="basic") as (browser, _):
        user = browser()
        await user.open("/login")
        box(user, "User name").value = LOGIN[0]
        box(user, "Password").value = LOGIN[1]
        user.find("Log in").click()
        await user.should_see("Add your first simulation")
        tab = User(user.http_client)
        await tab.open("/runs")
        user.find("Log out").click()
        await wait(lambda: tab.back_history[-1], lambda path: path == "/login")


@pytest.mark.asyncio
async def test_a_login_is_of_one_browser(pages):
    async with pages(DESFLOW_AUTH="basic") as (browser, _):
        user, other = browser(), browser()
        await user.open("/login")
        box(user, "User name").value = LOGIN[0]
        box(user, "Password").value = LOGIN[1]
        user.find("Log in").click()
        await user.should_see("Add your first simulation")
        await other.open("/")
        await other.should_see("User name")


@pytest.mark.asyncio
async def test_a_new_password_ends_the_logins_made_with_the_old_one(pages):
    async with pages(DESFLOW_AUTH="basic") as (browser, server):
        user = browser()
        await user.open("/login")
        box(user, "User name").value = LOGIN[0]
        box(user, "Password").value = LOGIN[1]
        user.find("Log in").click()
        await user.should_see("Add your first simulation")
        object.__setattr__(server.settings, "password", "another")
        await user.open("/")
        await user.should_see("User name")


@pytest.mark.asyncio
async def test_the_secret_is_kept_and_only_its_user_reads_the_folder(pages, work_dir):
    secret = work_dir / "ui-secret"
    async with pages():
        first = secret.read_text()
        assert len(first) == 64
        if sys.platform != "win32":
            assert secret.stat().st_mode & 0o777 == 0o600
            assert work_dir.stat().st_mode & 0o777 == 0o700
    async with pages():
        assert secret.read_text() == first
    secret.write_text("")
    async with pages():
        assert len(secret.read_text()) == 64


@pytest.mark.asyncio
async def test_the_first_page_lists_and_starts_simulations(pages, packers, work_dir):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        await upload(server, "broken", {"main.yaml": b"simulation: 5"})
        folder = work_dir / "storage" / "sims" / "Bad Name"
        folder.mkdir()
        (folder / "main.yaml").write_bytes(packers["main.yaml"])
        user = browser()
        await user.open("/sims")
        found = {row["name"]: row for row in rows(user, "sim_id")}
        assert found["packers"]["status"] == "ok"
        assert found["broken"]["status"] == "error"
        assert found["broken"]["error"]
        await server.files.sync()
        await user.should_see("sims/Bad Name is not used", retries=50)

        user.find(ui.table).trigger("start", "broken")
        await wait(lambda: user.notify.messages)
        assert user.back_history[-1] == "/sims"
        user.find(ui.table).trigger("start", "packers")
        run = await views.get_run(server, await started(user))
        assert (run.simulation, run.started_by) == ("packers", "ui")


@pytest.mark.asyncio
async def test_a_simulation_is_uploaded_on_the_first_page(pages, packers):
    async with pages() as (browser, server):
        user = browser()
        await user.open("/")
        box(user, "Name").value = "packers"
        given = [SmallFileUpload("main.yaml", "text/yaml", packers["main.yaml"])]
        for element in user.find(ui.upload).elements:
            with user:
                await element.handle_uploads(given)
        await wait(
            lambda: user.back_history[-1], lambda p: p == "/sims/packers?uploaded=new"
        )
        assert (await views.get_simulation(server, "packers")).files == ["main.yaml"]


@pytest.mark.asyncio
async def test_a_run_is_started_with_the_forms_values(pages, packers):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        user = browser()
        await user.open("/sims/packers")
        user.find("Start a run").click()
        await user.should_see("An empty field keeps the model's own value.")
        box(user, CAPACITY).value = "many"
        press(user, "Start")
        await user.should_see("packers, units: 'many' is not a whole number")
        box(user, CAPACITY).value = "9" * 20
        told = len(user.notify.messages)
        press(user, "Start")
        await wait(lambda: len(user.notify.messages) > told)
        box(user, CAPACITY).value = "2"
        box(user, "Until, in simulation seconds").value = 600
        box(user, "Seed").value = 7
        box(user, "Reason").value = "a test"
        press(user, "Start")
        run_id = await started(user)
        run = await wait(
            lambda: views.get_run(server, run_id), lambda r: r.status == "finished"
        )
        assert (run.until, run.seed, run.reason) == (600, 7, "a test")
        assert run.params[CAPACITY] == 2


@pytest.mark.asyncio
async def test_a_simulations_page_shows_its_files_and_graph(pages, packers):
    async with pages() as (browser, server):
        files = {**packers, "notes.py": b"# a note\n"}
        await upload(server, "packers", files)
        user = browser()
        await user.open("/sims/packers")
        user.find("Files").click()
        code = user.find(ui.code)
        text = packers["main.yaml"].decode().strip()
        assert [one.content.strip() for one in code.elements] == [text]
        user.find("Model").click()
        await user.should_see("packers is the busiest resource")
        (graph,) = [
            one for one in user.find(ui.element).elements if "nodes" in one.props
        ]
        assert {"source": "task:order", "target": "resource:packers"}.items() <= (
            next(e for e in graph.props["edges"] if e["kind"] == "uses").items()
        )
        assert graph.props["values"]["resource:packers"]["state"] == "Overloaded"

        choose(user, "resource:packers")
        await user.should_see("Units")
        await user.should_see("Utilisation")
        choose(user, None)
        await user.should_see("Choose a part of the model")


@pytest.mark.asyncio
async def test_a_version_that_cannot_be_read_shows_why(pages):
    async with pages() as (browser, server):
        await upload(server, "broken", {"main.yaml": b"simulation: 5"})
        user = browser()
        await user.open("/sims/broken")
        await user.should_see("simulation")
        await user.should_not_see("Start a run")


@pytest.mark.asyncio
async def test_a_runs_page_follows_changes_and_stops_it(pages, packers):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        request = schemas.RunRequest(simulation="packers", until=1_000_000, factor=0.1)
        run, _ = await services.start_run(server, request, "api")
        user = browser()
        await user.open(f"/runs/{run.run_id}")
        await wait(lambda: any(_points(user)))
        await wait(lambda: rows(user, "queue_length"))

        graph = choose(user, "resource:packers")
        await user.should_see("Charts of packers")
        chosen = choice(user, READINGS)
        assert chosen.value
        assert all("packers: " in chosen.options[path] for path in chosen.value)
        await wait(lambda: graph.props["values"]["resource:packers"].get("line"))
        assert "of 3 busy" in graph.props["values"]["resource:packers"]["line"]
        choose(user, None)

        user.find("Parameters").click()
        press(user, "Review changes")
        await wait(lambda: "Type a new value first" in user.notify.messages)
        box(user, CAPACITY).value = "5"
        press(user, "Review changes")
        await user.should_see("packers, units: 3 to 5")
        box(user, "Reason").value = "a queue"
        press(user, "Apply")
        await user.should_see("packers, units is now 3, and not 5", retries=50)
        await wait(lambda: box(user, CAPACITY).value == "")
        box(user, CAPACITY).value = "2"
        press(user, "Review changes")
        await user.should_see("packers, units: 3 to 2")
        # What was reviewed is applied, and a value typed since then stays
        box(user, CAPACITY).value = "1"
        press(user, "Apply")
        await user.should_see("packers, units is now 2.", retries=50)
        await wait(lambda: views.get_changes(server, run.run_id), lambda c: len(c) == 2)
        assert box(user, CAPACITY).value == "1"
        user.find("Changes").click()
        await wait(lambda: rows(user, "old"), lambda found: found[0]["new"] == "2")
        assert rows(user, "old")[0]["name"] == "packers, units"
        await wait(lambda: any(one.props["marks"] for one in charts(user)))
        press(user, "Undo")
        await wait(lambda: rows(user, "old"), lambda found: found[0]["new"] == "3")
        assert rows(user, "old")[0]["reason"] == "Undo"

        user.find("Stop").click()
        await wait(
            lambda: views.get_run(server, run.run_id), lambda r: r.status == "stopped"
        )
        await user.should_see("Stopped", retries=50)
        await user.should_see("Run again with changes")
        press(user, "Run again")
        again = await wait(
            lambda: views.list_runs(server, limit=1), lambda r: r[0].number == 2
        )
        assert again[0].reason == "Run 1 again"
        await services.stop_run(server, again[0].run_id)


@pytest.mark.asyncio
async def test_readings_that_start_later_join_the_charts_and_tables(
    pages, packers, monkeypatch
):
    async with pages() as (browser, server):
        from desflow.server.ui.pages import run as page

        def history(*names):
            series = {
                f"Shop.stats.tasks.pack.{name}": {
                    "interval": 1,
                    "points": [[1, 2]],
                    "label": name,
                }
                for name in names
            }
            return schemas.TelemetryHistory(series=series)

        found = history("queue_length")

        async def read(server, run_id):
            return found

        monkeypatch.setattr(page.views, "get_history", read)
        await upload(server, "packers", packers)
        request = schemas.RunRequest(simulation="packers", until=1_000_000, factor=0.1)
        run, _ = await services.start_run(server, request, "api")
        user = browser()
        await user.open(f"/runs/{run.run_id}")
        assert choice(user, READINGS).value == list(found.series)
        found = history("queue_length", "wait_mean")
        await wait(lambda: rows(user, "wait_mean"))
        assert choice(user, READINGS).value == list(found.series)
        # The user's own choice stays
        choice(user, READINGS).value = []
        found = history("queue_length", "wait_mean", "finished")
        await wait(lambda: rows(user, "finished"))
        assert choice(user, READINGS).value == []


@pytest.mark.asyncio
async def test_a_page_says_when_the_server_cannot_do_something(
    pages, packers, monkeypatch
):
    async with pages() as (browser, server):
        from desflow.server.ui.pages import simulation as page

        async def full(*args):
            raise OSError("the disk is full")

        monkeypatch.setattr(page.services, "start_run", full)
        await upload(server, "packers", packers)
        user = browser()
        await user.open("/sims/packers")
        press(user, "Start")
        await user.should_see("the disk is full")


@pytest.mark.asyncio
async def test_an_ended_run_keeps_its_page_and_its_downloads(
    pages, packers, monkeypatch
):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        request = schemas.RunRequest(simulation="packers", until=2000)
        run, _ = await services.start_run(server, request, "api")
        await wait(
            lambda: views.get_run(server, run.run_id), lambda r: r.status == "finished"
        )
        user = browser()
        await user.open(f"/runs/{run.run_id}")
        await user.should_see("Finished")
        assert any(_points(user))
        # The page says how the run went, and takes no more changes
        await user.should_see("at the end")
        choose(user, "resource:packers")
        await user.should_see(", estimate 120%")
        await user.should_see("The whole run")

        # The graph asks for the run's movements once it is to play them
        sent = []
        graph = tell(user, "played", True)
        assert graph.props["playable"]
        monkeypatch.setattr(graph, "run_method", lambda *args: sent.append(args))
        await user.should_see("The run at the time below the graph")
        tell(user, "want")
        name, movements = await wait(lambda: next(iter(sent), None))
        assert name == "play" and movements["complete"]
        assert movements["entities"][0]["steps"][0]["task"] == "order"
        tell(user, "played", False)
        await user.should_see("The whole run")
        await user.should_not_see("Review changes")
        user.find("Records").click()
        user.find("Telemetry as CSV").click()
        answer = await user.download.next()
        assert "queue_length" in answer.text


@pytest.mark.asyncio
async def test_the_pages_show_the_pattern_and_that_an_agent_is_waited_for(pages):
    async with pages() as (browser, server):
        model = (ROOT / "docs/snippets/yaml/slow_orders.yaml").read_bytes()
        await upload(server, "shop", {"main.yaml": model})
        user = browser()
        await user.open("/sims/shop")
        await user.should_see("Orders arrive at a shop and wait for a packer.")
        await user.should_see("shop, queue")
        request = schemas.EvaluationRequest(simulation="shop")
        made = await evaluations.start(server, request)
        await wait(
            lambda: views.get_run(server, made.evaluation_id),
            lambda r: r.status == "running",
        )
        await user.open(f"/runs/{made.evaluation_id}")
        await user.should_see("The simulation stands still until the agent")


@pytest.mark.asyncio
async def test_a_failed_run_shows_its_reason(pages, packers):
    async with pages() as (browser, server):
        strict = packers["main.yaml"].replace(b"strict: false", b"strict: true")
        await upload(server, "packers", {"main.yaml": strict})
        request = schemas.RunRequest(simulation="packers", until=1e9, factor=1e-7)
        run, _ = await services.start_run(server, request, "api")
        await wait(
            lambda: views.get_run(server, run.run_id), lambda r: r.status == "failed"
        )
        user = browser()
        await user.open(f"/runs/{run.run_id}")
        await user.should_see("RuntimeError: Simulation too slow for real time")


@pytest.mark.asyncio
async def test_the_runs_are_filtered_and_paged(pages, packers, monkeypatch):
    async with pages() as (browser, server):
        from desflow.server.ui.pages import runs as page

        monkeypatch.setattr(page, "PAGE", 2)
        await upload(server, "packers", packers)
        await upload(server, "others", packers)
        ids = []
        for name in ("packers", "packers", "others"):
            request = schemas.RunRequest(simulation=name, until=10)
            run, _ = await services.start_run(server, request, "api")
            ids.insert(0, run.run_id)
        user = browser()
        await user.open("/runs")

        def shown():
            return [row["run_id"] for row in rows(user, "reached")]

        assert shown() == ids[:2]
        user.find("Older").click()
        await wait(shown, lambda found: found == ids[2:])
        user.find("Newer").click()
        await wait(shown, lambda found: found == ids[:2])
        for select in user.find(ui.select).elements:
            if select.props["label"] == "Simulation":
                select.value = "others"
        await wait(shown, lambda found: found == ids[:1])


def _points(user):
    return [chart.points for chart in charts(user)]


def charts(user):
    return [one for one in elements(user, ui.element) if "marks" in one.props]


def choice(user, label):
    """The select with this label."""
    for element in elements(user, ui.select):
        if element.props.get("label") == label:
            return element
    raise AssertionError(f"no select {label}")


@pytest.mark.asyncio
async def test_the_first_page_shows_what_needs_attention_and_what_runs(pages, packers):
    async with pages() as (browser, server):
        user = browser()
        await user.open("/")
        press(user, "Add the packers example")
        await wait(lambda: user.back_history[-1], lambda p: p == "/sims/packers")
        await wait(
            lambda: views.get_simulation(server, "packers"),
            lambda sim: sim.parse_status == "ok",
        )
        strict = packers["main.yaml"].replace(b"strict: false", b"strict: true")
        await upload(server, "strict", {"main.yaml": strict})
        await upload(server, "broken", {"main.yaml": b"simulation: 5"})
        request = schemas.RunRequest(simulation="strict", until=1e9, factor=1e-7)
        failed, _ = await services.start_run(server, request, "api")
        await wait(
            lambda: views.get_run(server, failed.run_id), lambda r: r.status == "failed"
        )
        request = schemas.RunRequest(simulation="packers")
        await services.start_run(server, request, "api")
        schedule = schemas.ScheduleRequest(
            name="nightly", simulation="packers", cron="0 2 * * *"
        )
        await services.create_schedule(server, schedule)

        await user.open("/")
        await user.should_see("strict, run 1 failed")
        await user.should_see("Simulation too slow for real time")
        await user.should_see("broken cannot run")
        await user.should_see("packers, run 1")
        await user.should_see("1 of 2 places in use", retries=100)
        await user.should_see("packers, schedule nightly")
        await user.should_see("packers is the busiest", retries=100)
        await user.should_not_see("Add your first simulation")
        found = {row["name"]: row for row in rows(user, "recent")}
        assert [one["tone"] for one in found["strict"]["recent"]] == ["failed"]
        press(user, "Stop")
        await user.should_see("No run is active.", retries=100)


@pytest.mark.asyncio
async def test_an_earlier_run_fills_the_start_form_without_its_seed(pages, packers):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        request = schemas.RunRequest(
            simulation="packers", until=60, seed=7, params={CAPACITY: 2}
        )
        run, _ = await services.start_run(server, request, "api")
        user = browser()
        await user.open(f"/sims/packers?run={run.run_id}")
        await user.should_see("The values are those of run 1. Its seed is left out")
        assert box(user, CAPACITY).value == "2"
        assert box(user, "Until, in simulation seconds").value == 60
        assert box(user, "Seed").value is None


@pytest.mark.asyncio
async def test_an_upload_of_earlier_files_says_which_version_they_are(pages, packers):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        await upload(server, "packers", {**packers, "notes.py": b"# new"})
        await upload(server, "packers", packers)
        user = browser()
        await user.open("/sims/packers?uploaded=known")
        await user.should_see("These are the files of version 1, which is now the")
        names = [row["name"] for row in rows(user, "detected_at")]
        assert names == ["Version 2", "Version 1, current"]


@pytest.mark.asyncio
async def test_a_schedule_is_made_changed_and_deleted_on_its_page(pages, packers):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        user = browser()
        await user.open("/schedules")
        user.find("New schedule").click()
        await user.should_see("Runs missed while the server was stopped")
        box(user, "Name").value = "nightly"
        choice(user, "Simulation").value = "packers"
        await wait(
            lambda: [e for e in elements(user, ui.input) if CAPACITY in e._markers]
        )
        box(user, CAPACITY).value = "2"
        box(user, "Cron").value = "every night"
        user.find("Save").click()
        await wait(lambda: user.notify.messages)
        assert await views.list_schedules(server) == []
        box(user, "Cron").value = "0 2 * * *"
        box(user, "Seed").value = 7
        user.find("Save").click()
        (made,) = await wait(lambda: views.list_schedules(server))
        assert (made.name, made.cron, made.seed) == ("nightly", "0 2 * * *", 7)
        assert made.params == {CAPACITY: 2} and made.version is None
        (row,) = await wait(lambda: rows(user, "cron"))
        assert row["enabled"] and row["next_run_at"]

        user.find(ui.table).trigger("switch", row)
        await wait(
            lambda: views.get_schedule(server, made.schedule_id),
            lambda one: not one.enabled,
        )

        user.find(ui.table).trigger("edit", made.schedule_id)
        await wait(
            lambda: [
                e
                for e in elements(user, ui.input)
                if CAPACITY in e._markers and e.value == "2"
            ]
        )
        assert box(user, "Name").value == "nightly"
        box(user, "Cron").value = "0 3 * * *"
        user.find("Save").click()
        changed = await wait(
            lambda: views.get_schedule(server, made.schedule_id),
            lambda one: one.cron == "0 3 * * *",
        )
        assert (changed.params, changed.seed) == ({CAPACITY: 2}, 7)
        assert not changed.enabled

        user.find(ui.table).trigger("delete", row)
        await user.should_see("Delete the schedule nightly?")
        user.find("Delete it").click()
        await wait(lambda: views.list_schedules(server), lambda found: not found)


@pytest.mark.asyncio
async def test_a_schedule_keeps_its_version_and_parameters_when_edited(pages, packers):
    async with pages() as (browser, server):
        await upload(server, "packers", packers)
        pinned = (await views.get_simulation(server, "packers")).version
        request = schemas.ScheduleRequest(
            name="pinned",
            simulation="packers",
            version=pinned,
            cron="0 2 * * *",
            params={CAPACITY: 2},
        )
        made = await services.create_schedule(server, request)
        text = packers["main.yaml"].decode().replace("packers", "people")
        await upload(server, "packers", {"main.yaml": text.encode()})
        user = browser()
        await user.open("/schedules")
        user.find(ui.table).trigger("edit", made.schedule_id)
        await wait(lambda: elements(user, ui.dialog))
        await asyncio.sleep(0.3)  # what the form still loads would end here
        assert choice(user, "Version").value == pinned
        assert box(user, CAPACITY).value == "2"
        box(user, "Name").value = "renamed"
        user.find("Save").click()
        changed = await wait(
            lambda: views.get_schedule(server, made.schedule_id),
            lambda one: one.name == "renamed",
        )
        assert (changed.version, changed.params) == (pinned, {CAPACITY: 2})

        await wait(lambda: not elements(user, ui.dialog))
        user.find(ui.table).trigger("edit", made.schedule_id)
        # The form is filled once it has its parameters
        await wait(
            lambda: elements(user, ui.input),
            lambda found: any(CAPACITY in one._markers and one.value for one in found),
        )
        choice(user, "Version").value = "the current version"
        await user.should_see("and Save drops them", retries=50)


@pytest.mark.asyncio
async def test_a_secret_is_made_changed_and_deleted_on_its_page(pages, packers):
    async with pages(DESFLOW_SECRET_KEYS=new_key()) as (browser, server):
        await upload(server, "packers", packers)
        user = browser()
        await user.open("/secrets")

        def fill(value, simulations):
            (area,) = elements(user, ui.textarea)
            area.value = value
            (chosen,) = elements(user, ui.select)
            chosen.value = simulations

        user.find("New secret").click()
        await wait(lambda: elements(user, ui.dialog))
        box(user, "Name").value = "PATH"
        fill("a-value-to-hide", ["packers"])
        user.find("Save").click()
        await wait(lambda: user.notify.messages)
        assert (await views.list_secrets(server)).secrets == []
        box(user, "Name").value = "TOKEN"
        user.find("Save").click()
        (row,) = await wait(lambda: rows(user, "updated_by"))
        assert (row["name"], row["simulations"]) == ("TOKEN", "packers")
        assert "a-value-to-hide" not in str(row)

        # An empty value keeps the old one, and a simulation can come later
        await wait(lambda: not elements(user, ui.dialog))
        user.find(ui.table).trigger("edit", "TOKEN")
        await wait(lambda: elements(user, ui.dialog))
        (area,) = elements(user, ui.textarea)
        assert not area.value
        fill("", ["packers", "later"])
        user.find("Save").click()
        await wait(
            lambda: rows(user, "updated_by"),
            lambda found: found[0]["simulations"] == "later, packers",
        )
        assert await server.secrets.of("later") == {"TOKEN": "a-value-to-hide"}

        await wait(lambda: not elements(user, ui.dialog))
        user.find(ui.table).trigger("delete", "TOKEN")
        await user.should_see("Delete the secret TOKEN?")
        user.find("Delete it").click()
        await wait(lambda: rows(user, "updated_by"), lambda found: not found)


@pytest.mark.asyncio
async def test_every_page_says_that_the_scheduler_has_stopped(pages, monkeypatch):
    from desflow.server import app as app_module

    async def nothing(server):
        pass

    monkeypatch.setattr(app_module, "start_due", nothing)
    async with pages() as (browser, server):
        later = server.started_at + timedelta(seconds=31)
        server.clock = lambda: later
        user = browser()
        for path in ("/", "/runs", "/schedules"):
            await user.open(path)
            await user.should_see("The scheduler has not run yet", retries=50)


def test_the_pages_use_only_what_the_api_gives():
    """What a page shows or does, the API can too."""
    calls = re.compile(r"\b(services|views)\.([a-z]\w*)")

    def used(folder):
        return {
            match
            for path in (SERVER / folder).rglob("*.py")
            for match in calls.findall(path.read_text())
        }

    by_pages, by_routes = used("ui"), used("api")
    assert len(by_pages) > 10
    # The stream's route and the page's records both read the live run, and a caller of
    # the API sees from the empty answer that a run has no movements
    assert by_pages - by_routes <= {("views", "live_run"), ("views", "has_movements")}


def test_the_pages_reach_the_server_only_through_services_and_views():
    allowed = {
        "auth",
        "config",
        "context",
        "db",
        "domain",
        "errors",
        "readings",
        "schemas",
    }
    allowed |= {"services", "views"}
    for path in (SERVER / "ui").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                assert not node.level, f"{path}: import from desflow.server by name"
                names = [f"{node.module}.{alias.name}" for alias in node.names]
            else:
                continue
            for name in names:
                if name.startswith("desflow.server."):
                    assert name.split(".")[2] in allowed | {"ui"}, path
