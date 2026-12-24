"""The page of one run: its charts, parameters, records, changes and log."""

from typing import Any, Dict, List, Mapping, Sequence

import orjson
from nicegui import ui

from desflow.server import schemas, services, views
from desflow.server.domain import ENDED
from desflow.server.errors import NotFound
from desflow.server.ui import components
from desflow.server.ui.layout import Pages

# The charts a page chooses first: the readings most models are run for
_FIRST_CHARTS = ("queue_length", "utilization", "wait_mean", "finished")
_MOST_CHARTS = 4
_FEED_TYPES = ("event", "label", "change", "telemetry")
_FEED_LINES = 200


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """

    @pages.page("/runs/{run_id}", "Run")
    async def run(run_id: str) -> None:
        await _RunPage(pages, await views.get_run(pages.server, run_id)).build()


class _RunPage:
    """What one open page of a run shows, refreshed until the run has ended."""

    def __init__(self, pages: Pages, run: schemas.RunDetail):
        self._pages = pages
        self._server = pages.server
        self._run = run
        self._charts: Dict[str, ui.echart] = {}
        self._chosen: List[str] = []  # the page's own choice of charts
        self._history = schemas.TelemetryHistory()
        self._last_item = 0
        self._timers: List[ui.timer] = []

    async def build(self) -> None:
        """Lays the page out and fills it."""
        run = self._run
        with ui.row().classes("w-full items-center"):
            ui.link(run.simulation, f"/sims/{run.simulation}?version={run.version}")
            ui.label(run.run_id).classes("text-lg font-mono")
            self._status = ui.badge("")
            ui.space()
            self._stop = ui.button("Stop", on_click=self._ask_to_stop, color="negative")
        self._facts = ui.label()
        self._note = ui.label().classes("text-negative font-mono whitespace-pre-wrap")

        with ui.tabs() as self._tabs:
            names = ("Charts", "Statistics", "Parameters", "Records", "Changes", "Log")
            for name in names:
                ui.tab(name)
        with ui.tab_panels(self._tabs, value="Charts", keep_alive=True).classes(
            "w-full"
        ):
            with ui.tab_panel("Charts"):
                self._choice = (
                    ui.select(
                        [],
                        multiple=True,
                        label="Telemetry",
                        with_input=True,
                        on_change=self._draw,
                    )
                    .classes("w-full")
                    .props("use-chips")
                )
                self._grid = ui.grid(columns=2).classes("w-full")
            with ui.tab_panel("Statistics"):
                self._statistics = ui.column().classes("w-full")
                self._tables: Dict[str, ui.table] = {}
            with ui.tab_panel("Parameters"):
                await self._build_params()
            with ui.tab_panel("Records"):
                self._build_records()
            with ui.tab_panel("Changes"):
                columns = {
                    "sim_ts": "Simulation time",
                    "path": "Path",
                    "old": "Old",
                    "new": "New",
                    "source": "Source",
                    "actor": "By",
                    "reason": "Reason",
                }
                self._changes = components.table(columns, [], "change_id")
                self._left_out = ui.label()
            with ui.tab_panel("Log"):
                self._log = ui.label().classes(
                    "font-mono text-xs whitespace-pre-wrap break-all"
                )

        await self._refresh()
        await self._refresh_telemetry()
        self._timers = [
            ui.timer(1.0, self._refresh),
            ui.timer(2.0, self._refresh_telemetry),
        ]
        self._stop_when_ended()

    async def _refresh(self) -> None:
        """Shows the run's state, and the parts that change with it."""
        self._run = run = await views.get_run(self._server, self._run.run_id)
        self._status.text = run.status
        self._status.props(f"color={components.STATUS_COLORS[run.status]}")
        self._stop.visible = run.status in ("queued", "starting", "running")
        facts = {
            "Simulation time": components.reached(run.sim_ts, run.until),
            "Started (UTC)": components.when(run.started_at),
            "Ended (UTC)": components.when(run.ended_at),
            "By": components.started_by(run),
            "Seed": "" if run.seed is None else str(run.seed),
            "Reason": run.reason or "",
        }
        if run.live is not None:
            facts["Events"] = f"{run.live.records['events']:,}"
        self._facts.text = "  |  ".join(f"{k}: {v}" for k, v in facts.items() if v)
        self._note.text = _note(run)
        if run.live is not None:
            self._params.show(run.live.values)
        self._apply.enabled = run.status in ("starting", "running")
        await self._feed_new()
        changes = await views.get_changes(self._server, run.run_id)
        if len(changes) != len(self._changes.rows):
            self._changes.rows = [_change_row(change) for change in changes[::-1]]
        if run.changes_not_stored:
            self._left_out.text = (
                f"{run.changes_not_stored:,} later changes of the model are not kept."
            )
        self._log.text = await views.get_log(self._server, run.run_id)

    def _stop_when_ended(self) -> None:
        if self._run.status not in ENDED:
            return
        for timer in self._timers:
            timer.cancel()

    async def _refresh_telemetry(self) -> None:
        """Draws the charts and the statistics from the run's history."""
        self._history = await views.get_history(self._server, self._run.run_id)
        paths = sorted(self._history.series)
        if paths != self._choice.options:
            self._choice.set_options(paths)
            # Some readings start later. The user's own choice stays
            if (self._choice.value or []) == self._chosen:
                self._chosen = _first_charts(paths)
                self._choice.value = list(self._chosen)
        self._draw()
        self._fill_statistics()
        # The last look comes after the end, so it holds the run's last readings
        self._stop_when_ended()

    def _draw(self) -> None:
        chosen: List[str] = self._choice.value or []
        for path in [path for path in self._charts if path not in chosen]:
            self._charts.pop(path).delete()
        for path in chosen:
            if path not in self._charts:
                with self._grid:
                    self._charts[path] = ui.echart(_chart(path)).classes("w-full h-56")
            series = self._history.series.get(path)
            chart = self._charts[path]
            chart.options["series"][0]["data"] = series.points if series else []
            chart.update()

    def _fill_statistics(self) -> None:
        for kind, rows in statistics(self._history).items():
            columns = {"name": kind.rstrip("s").capitalize()}
            columns.update({key: key for row in rows for key in row if key != "name"})
            table = self._tables.get(kind)
            if table is None:
                with self._statistics:
                    self._tables[kind] = components.table(columns, rows, "name")
            else:
                table.columns = components.table_columns(columns)
                table.rows = rows

    async def _build_params(self) -> None:
        run = self._run
        found = await views.get_simulation(self._server, run.simulation, run.version)
        self._params = components.ParamInputs(found.registry_paths)
        self._params.show(run.params)
        reason = ui.input("Reason")

        async def change() -> None:
            with components.told():
                values = self._params.values()
                if not values:
                    ui.notify("Type a new value first")
                    return
                request = schemas.ParamsRequest(
                    params=values,
                    actor=self._pages.actor,
                    reason=reason.value or None,
                )
                result = await services.change_params(self._server, run.run_id, request)
                self._params.clear()
                for path, stored in result.applied.items():
                    ui.notify(f"{path} is now {stored.new}", type="positive")
                for path, why in result.rejected.items():
                    ui.notify(f"{path}: {why}", type="negative")
                for path in result.pending:
                    ui.notify(f"{path}: the run has not answered yet", type="warning")

        self._apply = ui.button("Apply", on_click=change)

    def _build_records(self) -> None:
        with ui.row().classes("items-center"):
            self._kinds = ui.select(
                list(_FEED_TYPES),
                multiple=True,
                value=["event", "label", "change"],
                label="Show",
                on_change=self._feed_again,
            ).classes("w-72")
            ui.button("Records as CSV", on_click=self._download_records).props("flat")
            ui.button("Telemetry as CSV", on_click=self._download_history).props("flat")
        ui.label("The newest records only. The simulation's own sinks have them all.")
        self._feed = ui.log(max_lines=_FEED_LINES).classes("w-full h-96")

    async def _feed_new(self) -> None:
        try:
            live = await views.live_run(self._server, self._run.run_id)
        except NotFound:
            return  # still queued, or ended long ago
        items = live.since(self._last_item, self._kinds.value)
        if items:
            self._last_item = items[-1][0]
        for _, kind, data in items[-_FEED_LINES:]:
            self._feed.push(f"{kind}  {orjson.dumps(data).decode()}")

    async def _feed_again(self) -> None:
        self._feed.clear()
        self._last_item = 0
        await self._feed_new()

    async def _download_records(self) -> None:
        with components.told():
            records = await views.get_records(
                self._server, self._run.run_id, ("event", "telemetry", "label")
            )
            ui.download.content(
                views.records_csv(records), f"{self._run.run_id}-records.csv"
            )

    async def _download_history(self) -> None:
        with components.told():
            history = await views.get_history(self._server, self._run.run_id)
            ui.download.content(
                views.history_csv(history), f"{self._run.run_id}-telemetry.csv"
            )

    async def _ask_to_stop(self) -> None:
        with components.told():
            await services.stop_run(self._server, self._run.run_id)
        await self._refresh()


def _note(run: schemas.RunDetail) -> str:
    if run.error:
        # The reason is the last line, and the Log tab has the ones before it
        return run.error.strip().rpartition("\n")[2]
    if run.not_responding_since is not None:
        since = components.when(run.not_responding_since)
        return (
            f"Not responding since {since} UTC. Stop it if it should not take so long."
        )
    if run.batches_left is not None:
        return f"Closing: the sinks have {run.batches_left} batches left to write."
    return ""


def _change_row(change: schemas.ParamChange) -> Dict[str, Any]:
    return {
        "change_id": change.change_id,
        "sim_ts": components.seconds(change.sim_ts),
        "path": change.path,
        "old": _value(change.old_value),
        "new": _value(change.new_value),
        "source": change.source,
        "actor": change.actor,
        "reason": change.reason,
    }


def _value(value: Any) -> str:
    return "no limit" if value is None else orjson.dumps(value).decode()


def _first_charts(paths: Sequence[str]) -> List[str]:
    wanted = [
        path for name in _FIRST_CHARTS for path in paths if path.endswith(f".{name}")
    ]
    return (wanted or list(paths))[:_MOST_CHARTS]


def _chart(path: str) -> Dict[str, Any]:
    return {
        "title": {"text": path, "textStyle": {"fontSize": 12}},
        "tooltip": {"trigger": "axis"},
        "grid": {"left": 60, "right": 20, "top": 40, "bottom": 30},
        "xAxis": {"type": "value", "min": "dataMin", "max": "dataMax"},
        "yAxis": {"type": "value"},
        "series": [{"type": "line", "showSymbol": False, "data": []}],
    }


def statistics(history: schemas.TelemetryHistory) -> Mapping[str, List[Dict[str, Any]]]:
    """The last reading of each built-in statistic, as a table for each kind of thing
    it is about, such as `resources`.

    Args:
        history: The run's telemetry.
    """
    tables: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for path, series in history.series.items():
        _, found, rest = path.partition(".stats.")
        kind, _, rest = rest.partition(".")
        name, _, reading = rest.rpartition(".")
        if found and name and series.points:
            row = tables.setdefault(kind, {}).setdefault(name, {"name": name})
            row[reading] = f"{series.points[-1][1]:,.4g}"
    return {kind: list(rows.values()) for kind, rows in sorted(tables.items())}
