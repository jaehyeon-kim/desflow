"""The page of one run: its graph with the present values, its charts and everything it
wrote."""

from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import orjson
from nicegui import ui

from desflow.server import readings, schemas, services, views
from desflow.server.domain import ENDED, EVALUATION, values_after
from desflow.server.errors import NotFound
from desflow.server.ui import components
from desflow.server.ui.chart import LineChart
from desflow.server.ui.graph import (
    FlowGraph,
    nothing_chosen,
    panel_head,
    run_values,
    value_rows,
    value_text,
)
from desflow.server.ui.layout import Pages, crumbs

# The charts a page chooses first: the readings most models are run for
_FIRST_CHARTS = (
    "queue_length",
    "utilization_avg",
    "wait_mean",
    "level",
    "in_system",
    "in_progress",
    "finished",
)
_MOST_CHARTS = 4
_CHANGEABLE = ("starting", "running")
_MOST_MARKS = 100
# How many changes the table of a run shows
_MOST_CHANGES = 500
_ERROR_LINES = 20
_FEED_TYPES = ("event", "label", "change", "telemetry")
_FEED_LINES = 200
_CHANGE_COLUMNS = {
    "sim_ts": "Simulation time",
    "name": "Parameter",
    "old": "Old",
    "new": "New",
    "source": "Source",
    "actor": "By",
    "reason": "Reason",
}


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """

    @pages.page("/runs/{run_id}", "Run")
    async def run(run_id: str) -> None:
        await _RunPage(pages, await views.get_run(pages.server, run_id)).build()


class _Texts:
    """Named texts in a box, which are changed in place while their names stay.

    Args:
        box: The element that holds them.
        make: Lays them out in the box, and gives the label of each text.
    """

    def __init__(
        self,
        box: ui.element,
        make: Callable[[Sequence[Tuple[str, ...]]], List[ui.label]],
    ):
        self._box = box
        self._make = make
        self._names: List[str] = []
        self._labels: List[ui.label] = []

    def show(self, rows: Sequence[Tuple[str, ...]]) -> None:
        """Shows the texts.

        Args:
            rows: The name, the text and what else `make` takes.
        """
        # What else a row has is laid out again when it changes
        names = [repr((row[0], *row[2:])) for row in rows]
        if names != self._names:
            self._names = names
            self._box.clear()
            with self._box:
                self._labels = self._make(rows)
        for label, row in zip(self._labels, rows):
            label.text = row[1]


class _RunPage:
    """What one open page of a run shows, refreshed until the run has ended."""

    def __init__(self, pages: Pages, run: schemas.RunDetail):
        self._pages = pages
        self._server = pages.server
        self._run = run
        self._graph: Optional[schemas.RunGraph] = None
        self._node: Optional[str] = None
        self._playable = self._played = False
        self._charts: Dict[str, LineChart] = {}
        self._chosen: List[str] = []  # the page's own choice of charts
        self._history = schemas.TelemetryHistory()
        self._marks: List[Dict[str, Any]] = []
        # The last value of each parameter the run was given or has changed
        self._changed: Dict[str, Any] = {}
        self._seen_changes = 0
        self._tables: Dict[str, ui.table] = {}
        self._inputs: Optional[components.ParamInputs] = None  # of the chosen part
        self._figures: Optional[_Texts] = None
        self._when: ui.label
        self._reviews: List[ui.button] = []
        self._last_item = 0
        self._timers: List[ui.timer] = []

    async def build(self) -> None:
        """Lays the page out and fills it."""
        run = self._run
        self._version = await views.get_simulation(
            self._server, run.simulation, run.version
        )
        self._names = {
            one.path: components.param_name(one) for one in self._version.registry_paths
        }
        name = components.run_name(run)
        ui.page_title(f"{name} | desflow")
        crumbs(
            {"Simulations": "/sims", run.simulation: f"/sims/{run.simulation}"},
            f"Run {run.number}",
        )
        with ui.element("div").classes("df-head"):
            ui.label(name).classes("df-title").props("role=heading")
            self._status = components.Tag(run.status)
            ui.link(
                f"Version {run.version_number}",
                f"/sims/{run.simulation}?version={run.version}",
            )
            with ui.element("div").classes("df-actions"):
                self._stop = ui.button("Stop", on_click=self._ask_to_stop)
                self._stop.classes("df-quiet")
                self._again = ui.element("div").classes("df-actions")
                with self._again:
                    ui.button("Run again", on_click=self._run_again)
                    ui.button(
                        "Run again with changes",
                        on_click=lambda: ui.navigate.to(
                            f"/sims/{run.simulation}?version={run.version}"
                            f"&run={run.run_id}"
                        ),
                    ).classes("df-quiet")
        self._facts = _Texts(ui.element("div").classes("df-facts"), _facts)
        self._progress = components.Progress()
        self._problem = ui.label().classes("df-notice df-warn").props("role=status")
        self._build_error()
        self._tiles = _Texts(ui.element("div").classes("df-tiles"), _tiles)
        self._build_applied()
        if self._version.has_graph:
            await self._build_graph()

        with ui.element("section").classes("df-section"):
            with ui.element("div").classes("df-head"):
                self._charts_title = ui.label("Charts").classes("df-heading")
                self._choice = (
                    ui.select(
                        {},
                        multiple=True,
                        label="Readings to draw",
                        with_input=True,
                        on_change=self._draw,
                    )
                    .classes("df-choice")
                    .props("use-chips")
                )
            self._grid = ui.element("div").classes("df-charts")
        await self._build_tabs()

        await self._refresh()
        await self._refresh_telemetry()
        self._timers = [
            ui.timer(1.0, self._refresh),
            ui.timer(2.0, self._refresh_telemetry),
        ]
        self._stop_when_ended()

    # --- Layout ---

    def _build_error(self) -> None:
        with ui.element("div").classes("df-notice df-bad df-section") as self._error:
            self._error_line = ui.label().classes("df-error")
            with ui.expansion("The lines before it", value=True).classes("w-full"):
                self._error_before = ui.label().classes("df-error df-scroll")
            ui.button(
                "Open the log", on_click=lambda: self._tabs.set_value("Log")
            ).props("dense").classes("df-quiet")
        self._error.visible = False

    def _build_applied(self) -> None:
        with ui.element("div").classes("df-notice df-head") as self._applied:
            self._applied_text = ui.label().classes("whitespace-pre-line")
            self._undo = ui.button("Undo", on_click=self._undo_change)
            self._undo.props("dense").classes("df-quiet")
        self._applied.visible = False
        self._before: Dict[str, Any] = {}

    async def _build_graph(self) -> None:
        self._graph = graph = await views.get_run_graph(self._server, self._run.run_id)
        self._at = ui.label().classes("df-soft df-small")
        with ui.element("div").classes("df-flow"):
            self._flow = FlowGraph(
                graph.model_dump(include={"nodes", "edges"}),
                run_values(graph),
                self._choose,
            )
            self._panel = ui.element("div").classes("df-flow-panel")
        with self._panel:
            nothing_chosen()

    async def _build_tabs(self) -> None:
        names = ("All readings", "Parameters", "Changes", "Records", "Log")
        with ui.tabs() as self._tabs:
            for name in names:
                ui.tab(name)
        with ui.tab_panels(self._tabs, value=names[0], keep_alive=True).classes(
            "w-full"
        ):
            with ui.tab_panel("All readings"):
                self._no_readings = ui.label("No readings yet").classes("df-soft")
                self._statistics = ui.element("div").classes("df-section")
            with ui.tab_panel("Parameters"), ui.element("div").classes("df-panel"):
                if self._version.registry_paths:
                    self._params = components.ParamInputs(
                        self._version.registry_paths, live=True
                    )
                    self._review_button(self._params)
                else:
                    self._params = components.ParamInputs([])
                    ui.label("This model has no parameter that can change.")
                self._params.show(self._values())
            with ui.tab_panel("Changes"):
                self._changes = components.table(
                    _CHANGE_COLUMNS,
                    [],
                    "change_id",
                    empty="No parameter has changed in this run",
                )
                self._left_out = ui.label().classes("df-soft")
            with ui.tab_panel("Records"):
                self._build_records()
            with ui.tab_panel("Log"):
                self._log = ui.label().classes("df-panel df-error")

    def _build_records(self) -> None:
        with ui.element("div").classes("df-head"):
            self._kinds = ui.select(
                list(_FEED_TYPES),
                multiple=True,
                value=["event", "label", "change"],
                label="Show",
                on_change=self._feed_again,
            ).classes("w-72")
            with ui.element("div").classes("df-actions"):
                for text, download in (
                    ("Records as CSV", self._download_records),
                    ("Telemetry as CSV", self._download_history),
                ):
                    ui.button(text, on_click=download).classes("df-quiet")
        ui.label("The newest records only. The simulation's own sinks have them all.")
        self._feed = ui.log(max_lines=_FEED_LINES).classes("w-full h-96")

    # --- Refresh ---

    async def _refresh(self) -> None:
        """Shows the run's state, and the parts that change with it."""
        self._run = run = await views.get_run(self._server, self._run.run_id)
        self._status.show(run.status)
        self._stop.visible = run.status in ("queued", "starting", "running")
        self._again.visible = run.status in ENDED and self._version.deleted_at is None
        self._facts.show(_run_facts(run))
        self._progress.show(run)
        problem = _problem(run)
        self._problem.text = problem
        self._problem.visible = bool(problem)
        self._show_error()
        if self._graph is not None:
            self._show_graph(await views.get_run_graph(self._server, run.run_id))
            await self._let_play()
        self._params.show(self._values())
        for button in self._reviews:
            button.enabled = run.status in _CHANGEABLE
        if run.status in ENDED:
            self._applied.visible = False
            for inputs in (self._params, self._inputs):
                self._close(inputs)
        await self._feed_new()
        await self._refresh_changes()
        self._log.text = (
            await views.get_log(self._server, run.run_id) or "The log is empty."
        )

    def _close(self, inputs: Optional[components.ParamInputs]) -> None:
        """Leaves only the values of the parameters, once the run takes no changes."""
        if inputs is not None:
            inputs.close()
        for button in self._reviews:
            button.visible = False

    def _stop_when_ended(self) -> None:
        if self._run.status not in ENDED:
            return
        for timer in self._timers:
            timer.cancel()

    def _show_error(self) -> None:
        run = self._run
        self._error.visible = run.error_line is not None
        if run.error_line is None:
            return
        self._error_line.text = run.error_line
        before = (run.error or "").rstrip().splitlines()[:-1][-_ERROR_LINES:]
        self._error_before.text = "\n".join(before) or "There are none."

    async def _let_play(self) -> None:
        """Lets the graph play the run, once it has ended and its record is there."""
        run_id = self._run.run_id
        if self._playable or self._run.status not in ENDED:
            return
        if not await views.has_movements(self._server, run_id):
            return
        self._playable = True

        async def read() -> Optional[Dict[str, Any]]:
            with components.told():
                movements = await views.get_movements(self._server, run_id)
                return movements.model_dump()
            return None

        def played(on: bool) -> None:
            self._played = on
            if self._graph is not None:
                self._show_graph(self._graph)

        self._flow.let_play(read, played)

    def _show_graph(self, graph: schemas.RunGraph) -> None:
        self._graph = graph
        self._flow.set_values(run_values(graph))
        if graph.sim_ts is None:
            self._at.text = "The run has not started yet."
        elif graph.active:
            self._at.text = (
                f"The values at {components.length(graph.sim_ts)} of simulation time"
            )
        elif self._played:
            self._at.text = "The run at the time below the graph"
        else:
            self._at.text = "The whole run: its counts, and the means of its resources"
        self._tiles.show(
            [
                (one.label, value_text(one.value, one.unit), one.note)
                for one in graph.numbers[:4]
            ]
        )
        self._show_panel()

    async def _refresh_changes(self) -> None:
        changes = await views.get_changes(self._server, self._run.run_id)
        if len(changes) != self._seen_changes:
            # Only what is new, because a timetable can make thousands of changes
            newest = changes[-_MOST_CHANGES:]
            self._changes.rows = [self._change_row(one) for one in newest[::-1]]
            before = self._changed if self._seen_changes else self._run.params
            self._changed = values_after(before, changes[self._seen_changes :])
            self._seen_changes = len(changes)
            self._marks = [
                {"at": one.sim_ts, "text": self._change_text(one)}
                for one in changes[-_MOST_MARKS:]
            ]
            self._draw()
        notes = []
        if len(changes) > _MOST_CHANGES:
            notes.append(
                f"The newest {_MOST_CHANGES} of {len(changes):,} changes are shown."
            )
        if self._run.changes_not_stored:
            notes.append(
                f"{self._run.changes_not_stored:,} later changes of the model are not "
                "kept."
            )
        self._left_out.text = " ".join(notes)

    async def _refresh_telemetry(self) -> None:
        """Draws the charts and the readings from the run's history."""
        self._history = await views.get_history(self._server, self._run.run_id)
        names = {
            path: reading_name(path, series)
            for path, series in sorted(self._history.series.items())
        }
        if names != self._choice.options:
            self._choice.set_options(names)
            # Some readings start later. The user's own choice stays
            if (self._choice.value or []) == self._chosen:
                self._choose_charts()
        self._draw()
        self._fill_statistics()
        # The last look comes after the end, so it holds the run's last readings
        self._stop_when_ended()

    # --- The chosen part of the model ---

    def _choose(self, node_id: Optional[str]) -> None:
        self._node = node_id
        self._reviews = self._reviews[:1] if self._version.registry_paths else []
        self._inputs = self._figures = None
        self._panel.clear()
        node = self._chosen_node()
        with self._panel:
            if node is None:
                nothing_chosen()
            else:
                panel_head({"kind": node.kind, "label": node.label})
                self._when = ui.label().classes("df-soft df-small")
                self._figures = _Texts(ui.element("div"), value_rows)
                if node.parameters:
                    ui.label("Parameters").classes("df-soft df-small")
                    self._inputs = components.ParamInputs(
                        node.parameters, False, live=True
                    )
                    self._review_button(self._inputs)
                    if self._run.status in ENDED:
                        self._close(self._inputs)
                if node.opaque:
                    ui.label(
                        "This part is Python code, which the graph cannot look into."
                    ).classes("df-soft df-small")
        self._show_panel()
        self._charts_title.text = f"Charts of {node.label}" if node else "Charts"
        self._choose_charts()

    def _chosen_node(self) -> Optional[schemas.RunNode]:
        nodes = self._graph.nodes if self._graph is not None else []
        return next((one for one in nodes if one.id == self._node), None)

    def _show_panel(self) -> None:
        node = self._chosen_node()
        if node is None or self._figures is None or self._graph is None:
            return
        # The player moves the graph alone, so the figures say when they are from
        self._when.text = "Now" if self._graph.active else "At the end of the run"
        # Beside what a run measured, what the formulas said before it
        estimates = {
            one.label: f", estimate {value_text(one.estimate, one.unit)}"
            for one in node.results
            if one.estimate is not None
        }
        self._figures.show(
            [
                (
                    one.label,
                    value_text(one.value, one.unit) + estimates.get(one.label, ""),
                    one.description,
                )
                for one in node.readings
            ]
            or [("Readings", "none yet", "")]
        )
        if self._inputs is not None:
            self._inputs.show({one.path: one.value for one in node.parameters})

    def _values(self) -> Mapping[str, Any]:
        """The present values of the parameters, or the last ones."""
        if self._run.live is not None and self._run.live.values:
            return self._run.live.values
        if self._graph is None:
            return self._changed or self._run.params
        listed = [one for node in self._graph.nodes for one in node.parameters]
        return {one.path: one.value for one in [*listed, *self._graph.parameters]}

    # --- Charts and readings ---

    def _choose_charts(self) -> None:
        """Chooses the charts of the chosen part, or of the whole model."""
        node = self._chosen_node()
        paths = [
            path
            for path, series in self._history.series.items()
            if node is None or series.node == node.id
        ]
        self._chosen = _first_charts(sorted(paths))
        self._choice.value = list(self._chosen)

    def _draw(self) -> None:
        chosen: List[str] = self._choice.value or []
        for path in [path for path in self._charts if path not in chosen]:
            self._charts.pop(path).delete()
        for path in chosen:
            series = self._history.series.get(path)
            if series is None:
                continue
            if path not in self._charts:
                counts = series.unit in ("", readings.UNITS) and not (
                    path.endswith(("_avg", "_mean"))
                )
                with self._grid:
                    self._charts[path] = LineChart(
                        reading_name(path, series), series.unit, counts
                    )
            self._charts[path].set_points(series.points, self._marks)

    def _fill_statistics(self) -> None:
        for title, (columns, rows) in statistics(self._history).items():
            table = self._tables.get(title)
            if table is None:
                with self._statistics:
                    ui.label(title).classes("df-heading")
                    self._tables[title] = components.table(columns, rows, "name")
            elif rows != table.rows:
                table.columns = components.table_columns(columns)
                table.rows = rows
        self._no_readings.visible = not self._tables

    # --- Changes ---

    def _review_button(self, inputs: components.ParamInputs) -> None:
        async def review() -> None:
            with components.told():
                lines = inputs.changes()
                if not lines:
                    ui.notify("Type a new value first")
                    return
                # The inputs can change while the dialog is open
                values, typed = inputs.values(), inputs.typed()
                agreed, reason = await _review(lines)
                if agreed and await self._change(values, reason):
                    inputs.clear(typed)

        button = ui.button("Review changes", on_click=review)
        button.enabled = self._run.status in _CHANGEABLE
        self._reviews.append(button)

    async def _change(self, values: Dict[str, Any], reason: Optional[str]) -> bool:
        """Changes parameters, and says what the run stored."""
        with components.told():
            request = schemas.ParamsRequest(
                params=values, actor=self._pages.actor, reason=reason
            )
            result = await services.change_params(
                self._server, self._run.run_id, request
            )
            lines = []
            for path, one in result.applied.items():
                line = f"{self._names[path]} is now {components.plain(one.new)}"
                if one.new != one.requested:
                    line += (
                        f", and not {components.plain(one.requested)}, because the "
                        "model limits it"
                    )
                lines.append(f"{line}.")
            lines += [f"{self._names[p]}: {why}" for p, why in result.rejected.items()]
            lines += [
                f"{self._names[path]}: the run has not answered yet."
                for path in result.pending
            ]
            self._before = {path: one.old for path, one in result.applied.items()}
            changes = await views.get_changes(self._server, self._run.run_id)
            for path, one in result.applied.items():
                # The model lowers the capacity in use just before its limit
                name, _, last = path.rpartition(".")
                at = next(
                    (
                        i
                        for i in range(len(changes) - 1, 0, -1)
                        if (changes[i].path, changes[i].sim_ts) == (path, one.sim_ts)
                    ),
                    0,
                )
                lowered = changes[at - 1] if at else None
                if (
                    last == "max_cap"
                    and lowered is not None
                    and lowered.path == f"{name}.current_cap"
                    and lowered.sim_ts == one.sim_ts
                ):
                    self._before.setdefault(lowered.path, lowered.old_value)
            self._applied_text.text = "\n".join(lines)
            self._applied.visible = True
            self._undo.visible = bool(self._before)
            await self._refresh()
            return True
        return False

    async def _undo_change(self) -> None:
        await self._change(self._before, "Undo")

    def _change_name(self, change: schemas.ParamChange) -> str:
        name = self._names.get(change.path, change.path)
        return name if change.key is None else f"{name}, key {change.key}"

    def _change_row(self, change: schemas.ParamChange) -> Dict[str, Any]:
        return {
            "change_id": change.change_id,
            "sim_ts": components.length(change.sim_ts),
            "sim_ts_full": f"{change.sim_ts:g} s",
            "name": self._change_name(change),
            "name_full": change.path,
            "old": components.plain(change.old_value),
            "new": components.plain(change.new_value),
            "source": change.source,
            "actor": change.actor,
            "reason": change.reason,
        }

    def _change_text(self, change: schemas.ParamChange) -> str:
        text = (
            f"{self._change_name(change)}: "
            f"{components.plain(change.old_value)} to "
            f"{components.plain(change.new_value)}, by {change.actor or change.source}"
        )
        return f"{text}: {change.reason}" if change.reason else text

    # --- Records and actions ---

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

    async def _run_again(self) -> None:
        """Starts a run with the same version, values and seed."""
        run = self._run
        with components.told():
            request = schemas.RunRequest(
                simulation=run.simulation,
                version=run.version,
                params=run.params,
                until=run.until,
                factor=run.factor,
                seed=run.seed,
                logical_start_time=run.logical_start_time,
                go_live_at=run.go_live_at,
                actor=self._pages.actor,
                reason=f"Run {run.number} again",
            )
            started, _ = await services.start_run(self._server, request, "ui")
            ui.navigate.to(f"/runs/{started.run_id}")


async def _review(lines: Sequence[str]) -> Tuple[bool, Optional[str]]:
    """Asks whether to make these changes, and why."""
    with ui.dialog() as dialog, ui.card().classes("df-dialog"):
        ui.label("Change the run").classes("df-heading")
        for line in lines:
            ui.label(line)
        reason = ui.input("Reason").classes("w-full")
        with ui.element("div").classes("df-actions"):
            ui.button("Apply", on_click=lambda: dialog.submit(True))
            ui.button("Cancel", on_click=lambda: dialog.submit(False)).classes(
                "df-quiet"
            )
    agreed = await dialog
    given = reason.value or None
    dialog.delete()
    return bool(agreed), given


def _facts(rows: Sequence[Tuple[str, ...]]) -> List[ui.label]:
    labels = []
    for name, text, copied in rows:
        with ui.element("div"):
            ui.label(name)
            label = ui.label(text)
            labels.append(label)
            if copied:
                label.classes("df-mono df-copy").props("role=button tabindex=0")
                label.on("click", lambda text=copied: _copy(text))
                label.on("keydown.enter", lambda text=copied: _copy(text))
                with label:
                    ui.tooltip("Copy")
    return labels


def _copy(text: str) -> None:
    ui.clipboard.write(text)
    ui.notify("Copied")


def _tiles(rows: Sequence[Tuple[str, ...]]) -> List[ui.label]:
    labels = []
    for name, text, note in rows:
        with ui.element("div").classes("df-tile"):
            ui.label(name)
            labels.append(ui.label(text))
            ui.label(note)
    return labels


def _run_facts(run: schemas.RunDetail) -> List[Tuple[str, ...]]:
    took = None
    if run.started_at is not None and run.ended_at is not None:
        took = (run.ended_at - run.started_at).total_seconds()
    facts = [
        ("Started by", components.started_by(run), ""),
        ("Started (UTC)", components.when(run.started_at), ""),
        ("Took", components.length(took), ""),
        ("Seed", "" if run.seed is None else str(run.seed), ""),
        ("Reason", run.reason or "", ""),
        ("Events", f"{run.live.records['events']:,}" if run.live else "", ""),
        ("Id", run.run_id, run.run_id),
    ]
    return [row for row in facts if row[1]]


def _problem(run: schemas.RunDetail) -> str:
    if run.not_responding_since is not None:
        since = components.when(run.not_responding_since)
        return (
            f"Not responding since {since} UTC. Stop it if it should not take so long."
        )
    if run.batches_left is not None:
        return f"Closing: the sinks have {run.batches_left} batches left to write."
    if run.started_by == EVALUATION and run.status == "running":
        return (
            "An AI agent is evaluated on this run. The simulation stands still until the "
            "agent lets it go on."
        )
    if run.live is not None and run.live.dropped:
        return (
            f"This page missed {run.live.dropped:,} records. The simulation's own sinks "
            "are not affected."
        )
    return ""


def _first_charts(paths: Sequence[str]) -> List[str]:
    wanted = [
        path for name in _FIRST_CHARTS for path in paths if path.endswith(f".{name}")
    ]
    return (wanted or list(paths))[:_MOST_CHARTS]


def _owner(path: str) -> str:
    """What a built-in statistic is about, such as `packers`."""
    return path.partition(".stats.")[2].partition(".")[2].rpartition(".")[0]


def reading_name(path: str, series: schemas.SeriesPoints) -> str:
    """A reading in words, such as `packers: Waiting`.

    Args:
        path: Its telemetry name.
        series: Its points and names.
    """
    return path if series.label is None else f"{_owner(path)}: {series.label}"


_Table = Tuple[Dict[str, str], List[Dict[str, Any]]]


def statistics(history: schemas.TelemetryHistory) -> Dict[str, _Table]:
    """The last value of each reading: the columns and rows of a table for each kind of
    thing they are about, and one of the rest.

    Args:
        history: The run's telemetry.
    """
    tables: Dict[str, Tuple[Dict[str, str], Dict[str, Dict[str, Any]]]] = {}
    own: List[Dict[str, Any]] = []
    for path, series in sorted(history.series.items()):
        if not series.points:
            continue
        text = value_text(series.points[-1][1], series.unit)
        if series.label is None:
            own.append({"name": path, "value": text})
            continue
        kind = path.partition(".stats.")[2].partition(".")[0].capitalize()
        columns, rows = tables.setdefault(kind, ({"name": kind[:-1]}, {}))
        reading = path.rpartition(".")[2]
        columns[reading] = series.label
        rows.setdefault(_owner(path), {"name": _owner(path)})[reading] = text
    found = {
        kind: (columns, list(rows.values()))
        for kind, (columns, rows) in sorted(tables.items())
    }
    if own:
        found["Other readings"] = ({"name": "Reading", "value": "Value"}, own)
    return found
