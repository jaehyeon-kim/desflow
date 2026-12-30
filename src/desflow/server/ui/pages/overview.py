"""The first page: what needs attention, what runs now, what starts next, and the
simulations."""

from datetime import timedelta
from typing import Dict, List, NamedTuple, Optional, Sequence

from nicegui import ui

from desflow.server import schemas, services, views
from desflow.server.ui import components
from desflow.server.ui.layout import Pages
from desflow.server.ui.pages.simulations import SimulationTable

_ATTENTION_FOR = timedelta(hours=24)
_MOST_LISTED = 5
_MOST_ACTIVE = 100


class _Problem(NamedTuple):
    """A line of the list that needs attention."""

    title: str
    link: Optional[str]
    reason: str


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """

    @pages.page("/", "Overview")
    async def overview() -> None:
        await _Overview(pages).build()


class _Overview:
    """What one open first page shows, refreshed while it is open."""

    def __init__(self, pages: Pages):
        self._pages = pages
        self._server = pages.server
        self._problems: Optional[List[_Problem]] = None
        self._next: Optional[List[str]] = None
        self._cards: Dict[str, _RunCard] = {}

    async def build(self) -> None:
        """Lays the page out and fills it."""
        ui.label("Overview").classes("df-title").props("role=heading")
        with ui.element("section").classes("df-section") as self._attention:
            ui.label("Needs attention").classes("df-heading")
            self._problem_list = ui.element("div").classes("df-list")
        with ui.element("section").classes("df-section") as self._running:
            with ui.element("div").classes("df-head"):
                ui.label("Running now").classes("df-heading")
                self._places = ui.label().classes("df-soft")
            self._run_cards = ui.element("div").classes("df-cards")
            self._idle = ui.label("No run is active.").classes("df-soft")
        with ui.element("section").classes("df-section") as self._due:
            ui.label("Next scheduled runs").classes("df-heading")
            self._due_list = ui.element("div").classes("df-list")
        with ui.element("section").classes("df-section") as self._simulations:
            ui.label("Simulations").classes("df-heading")
            self._table = SimulationTable(self._pages)
        self._first_steps = _FirstSteps(self._pages)
        await self._refresh()
        ui.timer(2.0, self._refresh)

    async def _refresh(self) -> None:
        found = await views.list_simulations(self._server)
        active = await views.list_runs(
            self._server, status="active", limit=_MOST_ACTIVE
        )
        schedules = await views.list_schedules(self._server)
        health = await views.get_health(self._server)
        bad = await views.list_runs(
            self._server,
            status="failed,lost",
            limit=_MOST_LISTED + 1,
            ended_after=self._server.clock() - _ATTENTION_FOR,
        )
        self._show_problems(_problems(found, active, schedules, bad, health))
        self._show_active(active)
        self._places.text = (
            f"{health.active_runs} of {health.max_runs} places in use"
            + (
                f", {health.queued_runs} waiting for a place"
                if health.queued_runs
                else ""
            )
            + (
                f"; the newest {_MOST_ACTIVE} are shown"
                if len(active) == _MOST_ACTIVE
                else ""
            )
        )
        # One of a folder that was removed starts nothing until it is back
        names = {one.name for one in found.sims}
        self._show_due([one for one in schedules if one.simulation in names])
        self._table.show(found.sims)
        new = not found.sims
        self._first_steps.box.visible = new
        for section in (self._running, self._simulations):
            section.visible = not new

    def _show_problems(self, problems: List[_Problem]) -> None:
        self._attention.visible = bool(problems)
        if problems == self._problems:
            return
        self._problems = problems
        self._problem_list.clear()
        with self._problem_list:
            for one in problems:
                with ui.element("div").classes("df-problem"):
                    ui.element("span").classes("df-icon df-failed")
                    with ui.element("div"):
                        if one.link:
                            ui.link(one.title, one.link)
                        else:
                            ui.label(one.title)
                        ui.label(one.reason).classes("df-soft df-small")

    def _show_active(self, active: Sequence[schemas.RunSummary]) -> None:
        shown = {run.run_id: run for run in active}
        for run_id in [run_id for run_id in self._cards if run_id not in shown]:
            self._cards.pop(run_id).card.delete()
        for run_id, run in shown.items():
            if run_id not in self._cards:
                with self._run_cards:
                    self._cards[run_id] = _RunCard(self._pages, run)
            self._cards[run_id].show(run)
        self._idle.visible = not shown

    def _show_due(self, schedules: Sequence[schemas.ScheduleDetail]) -> None:
        due = sorted(
            ((one.next_run_at, one) for one in schedules if one.next_run_at),
            key=lambda pair: pair[0],
        )[:_MOST_LISTED]
        self._due.visible = bool(due)
        lines = [
            f"{components.ago(at)}: {one.simulation}, schedule {one.name}"
            for at, one in due
        ]
        if lines == self._next:
            return
        self._next = lines
        self._due_list.clear()
        with self._due_list:
            for line, (at, _) in zip(lines, due):
                with ui.link(target="/schedules"):
                    ui.label(line)
                    ui.tooltip(f"{components.when(at)} UTC")


def _problems(
    found: schemas.SimulationList,
    active: Sequence[schemas.RunSummary],
    schedules: Sequence[schemas.ScheduleDetail],
    bad: Sequence[schemas.RunSummary],
    health: schemas.Health,
) -> List[_Problem]:
    problems = []
    if health.workers == 0:
        problems.append(
            _Problem(
                "No worker is running",
                None,
                "Runs stay queued until a `desflow worker` starts.",
            )
        )
    problems += [
        _Problem(
            f"{components.run_name(run)} does not respond",
            f"/runs/{run.run_id}",
            f"Its simulation has not moved since "
            f"{components.when(run.not_responding_since)} UTC.",
        )
        for run in active
        if run.not_responding_since is not None
    ]
    problems += [
        _Problem(
            f"{components.run_name(run)} {'failed' if run.status == 'failed' else 'was lost'}",
            f"/runs/{run.run_id}",
            f"{components.ago(run.ended_at)}: {run.error_line or 'no reason is known'}",
        )
        for run in bad[:_MOST_LISTED]
    ]
    if len(bad) > _MOST_LISTED:
        problems.append(
            _Problem(
                "More runs failed or were lost in the last 24 hours",
                "/runs?status=failed,lost&days=1",
                "The list has every one of them.",
            )
        )
    problems += [
        _Problem(f"Schedule {one.name}", "/schedules", one.last_error)
        for one in schedules
        if one.last_error
    ]
    problems += [
        _Problem(f"{one.name} cannot run", f"/sims/{one.name}", one.parse_error or "")
        for one in found.sims
        if one.parse_status == "error"
    ]
    problems += [
        _Problem(f"The folder sims/{one.folder} is not used", None, one.error)
        for one in found.rejected
    ]
    return problems


class _RunCard:
    """An active run."""

    def __init__(self, pages: Pages, run: schemas.RunSummary):
        async def stop() -> None:
            with components.told():
                await services.stop_run(pages.server, run.run_id)

        with ui.element("div").classes("df-panel") as self.card:
            with ui.element("div").classes("df-head"):
                ui.link(components.run_name(run), f"/runs/{run.run_id}").classes(
                    "df-heading"
                )
                self._status = components.Tag(run.status)
                self._stop = ui.button("Stop", on_click=stop)
                self._stop.props("dense").classes("df-quiet df-actions")
            self._progress = components.Progress()
            self._busiest = ui.label().classes("df-soft df-small")

    def show(self, run: schemas.RunSummary) -> None:
        self._status.show(run.status)
        self._stop.visible = run.status != "stopping"
        self._progress.show(run)
        one = run.busiest
        self._busiest.text = (
            "No reading yet"
            if one is None
            else f"{one.name} is the busiest: {one.utilization:.0f}% used on average, "
            f"{one.queue_length:g} waiting"
        )


class _FirstSteps:
    """What an empty server says to do."""

    def __init__(self, pages: Pages):
        async def example() -> None:
            with components.told():
                added = await services.add_example(pages.server)
                ui.navigate.to(f"/sims/{added.name}")

        with ui.element("div").classes("df-panel df-section") as self.box:
            ui.label("Add your first simulation").classes("df-heading")
            with ui.element("ol").classes("df-steps"):
                for step in (
                    "Upload a model, a YAML or a Python file.",
                    "Look at its graph, and start a run.",
                    "Change a value while it runs, and watch what follows.",
                ):
                    with ui.element("li"):
                        ui.label(step)
            components.upload_form(pages)
            with ui.element("div").classes("df-head"):
                ui.label("No model at hand?").classes("df-soft")
                ui.button("Add the packers example", on_click=example).classes(
                    "df-quiet"
                )
