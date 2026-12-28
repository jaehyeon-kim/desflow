"""The page of one simulation: its model, runs, versions and files."""

from typing import Any, Awaitable, Callable, Dict, Optional

from nicegui import events, ui

from desflow.server import schemas, services, views
from desflow.server.ui import components
from desflow.server.ui.graph import show_graph
from desflow.server.ui.layout import Pages, crumbs

# How much of a file the page shows, because the server colours the whole text
_MOST_SHOWN = 200_000

_EXPLAINED = (
    "A version is a saved copy of this simulation's files. The server makes a new one "
    "each time the files change, and a run always keeps the version it started with."
)


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/sims/{name}", "Simulation")
    async def simulation(
        name: str,
        version: Optional[str] = None,
        uploaded: Optional[str] = None,
        run: Optional[str] = None,
    ) -> None:
        found = await views.get_simulation(server, name, version)
        shown = next(one for one in found.versions if one.version == found.version)
        usable = found.parse_status == "ok" and found.deleted_at is None
        form = _StartForm(pages, found) if usable else None
        ui.page_title(f"{name} | desflow")

        with ui.dialog() as upload, ui.card().classes("df-dialog"):
            ui.label(f"Upload new files of {name}").classes("df-heading")
            ui.label("They replace the simulation's folder as a new version.")
            components.upload_form(pages, name)

        tabs: ui.tabs
        crumbs({"Simulations": "/sims"}, name)
        with ui.element("div").classes("df-head"):
            ui.label(name).classes("df-title").props("role=heading")
            components.Tag(found.parse_status)
            current = ", current" if shown.is_current else ""
            with ui.button(
                f"Version {shown.number}{current}, {components.ago(shown.detected_at)}",
                on_click=lambda: tabs.set_value("Versions"),
            ) as button:
                ui.tooltip(_EXPLAINED)
            button.props("dense").classes("df-quiet")
            with ui.element("div").classes("df-actions"):
                ui.button("Upload new files", on_click=upload.open).classes("df-quiet")
                if form is not None:
                    ui.button("Start a run", on_click=form.open)
        if found.pattern is not None:
            _about(found.pattern)
        _notices(found, shown, uploaded)

        with ui.tabs() as tabs:
            for title in ("Model", "Runs", "Versions", "Files"):
                ui.tab(title)
        with ui.tab_panels(tabs, value="Model" if usable else "Files").classes(
            "w-full"
        ):
            with ui.tab_panel("Model"):
                if found.has_graph:
                    show_graph(
                        await views.get_graph(server, name, found.version),
                        found.registry_paths,
                    )
                else:
                    ui.label("This version has no graph.")
            with ui.tab_panel("Runs"):
                refresh = await _runs(pages, name)
            with ui.tab_panel("Versions"):
                _versions(found)
            with ui.tab_panel("Files"):
                await _files(pages, found)
        # Last, because NiceGUI sends a page as soon as it has a timer
        ui.timer(2.0, refresh)
        if found.parse_status == "pending":
            _reload_when_read(pages, name, found.version)
        if run is not None and form is not None:
            earlier = await views.get_run(server, run)
            if earlier.simulation == name:
                form.fill(earlier)
                form.open()


def _about(pattern: schemas.Pattern) -> None:
    """What the `pattern` block says about the simulation."""
    with ui.element("div").classes("df-facts"):
        if pattern.description:
            ui.label(pattern.description)
        if pattern.tags:
            ui.label(", ".join(pattern.tags)).classes("df-soft")


def _notices(
    found: schemas.SimulationDetail,
    shown: schemas.VersionSummary,
    uploaded: Optional[str],
) -> None:
    if uploaded and shown.is_current:
        ui.label(
            f"These are the files of version {shown.number}, which is now the current "
            "version."
            if uploaded == "known"
            else f"Version {shown.number} is now the current version."
        ).classes("df-notice")
    if found.deleted_at is not None:
        ui.label("This simulation is deleted. Its versions and runs stay.").classes(
            "df-notice"
        )
    elif not shown.is_current:
        with ui.element("div").classes("df-notice df-head"):
            ui.label(
                f"You are looking at version {shown.number}. The current version is "
                f"{found.version_number}."
            )
            ui.link("Show the current version", f"/sims/{found.name}")
    if found.parse_error:
        ui.label(found.parse_error).classes("df-notice df-bad df-error")


def _reload_when_read(pages: Pages, name: str, version: str) -> None:
    async def look() -> None:
        found = await views.get_simulation(pages.server, name, version)
        if found.parse_status != "pending":
            timer.cancel()
            ui.navigate.reload()

    timer = ui.timer(1.0, look)


class _StartForm:
    """The dialog that starts a run. A field left empty keeps the model's own value."""

    def __init__(self, pages: Pages, found: schemas.SimulationDetail):
        self._pages = pages
        self._found = found
        with (
            ui.dialog().props("position=right full-height") as self._dialog,
            ui.card().classes("df-side"),
        ):
            ui.label(f"Start a run of {found.name}").classes("df-heading")
            self._about = ui.label("An empty field keeps the model's own value.")
            self._about.classes("df-soft")
            self._params = components.ParamInputs(found.registry_paths)
            ui.label("Run").classes("df-group")
            until = "no end" if found.until is None else f"{found.until:g}"
            factor = "" if found.factor is None else f"{found.factor:g}"
            fields: Dict[str, Any] = {
                "until": ui.number("Until, in simulation seconds", placeholder=until),
                "factor": ui.number(
                    "Real seconds for each simulation second", placeholder=factor
                ),
            }
            ui.label("0 runs as fast as possible, and 1 in real time.").classes(
                "df-soft df-small"
            )
            fields["reason"] = ui.input("Reason")
            with ui.expansion("More settings").classes("w-full"):
                fields["seed"] = ui.number("Seed", placeholder="random", precision=0)
                fields["logical_start_time"] = ui.input(
                    "Logical start time", placeholder="now, -1d or a time"
                )
                fields["go_live_at"] = ui.input(
                    "Go live at", placeholder="now, 1h or a time"
                )
            for box in fields.values():
                box.classes("w-full").props("stack-label")
            self._fields = fields
            with ui.element("div").classes("df-actions"):
                ui.button("Start", on_click=self._start)
                ui.button("Cancel", on_click=self._dialog.close).classes("df-quiet")

    def open(self) -> None:
        """Shows the dialog."""
        self._dialog.open()

    def fill(self, run: schemas.RunDetail) -> None:
        """Puts in the values an earlier run was started with, apart from its seed.

        Args:
            run: The run.
        """
        self._params.fill(run.params)
        for name in ("until", "factor", "logical_start_time", "go_live_at"):
            self._fields[name].value = getattr(run, name)
        self._about.text = (
            f"The values are those of run {run.number}. Its seed is left out, so this "
            "run draws other random numbers."
        )

    async def _start(self) -> None:
        with components.told():
            given = {name: box.value for name, box in self._fields.items()}
            for name in ("reason", "logical_start_time", "go_live_at"):
                given[name] = given[name] or None
            if given["seed"] is not None:
                given["seed"] = int(given["seed"])
            request = schemas.RunRequest(
                simulation=self._found.name,
                version=self._found.version,
                params=self._params.values(),
                actor=self._pages.actor,
                **given,
            )
            run, _ = await services.start_run(self._pages.server, request, "ui")
            ui.navigate.to(f"/runs/{run.run_id}")


async def _runs(pages: Pages, name: str) -> Callable[[], Awaitable[None]]:
    """Lists the newest runs, and gives what refreshes the list."""
    runs = components.table(
        components.RUN_COLUMNS,
        [],
        "run_id",
        link="name",
        empty="No run of this simulation yet",
    )

    async def refresh() -> None:
        listed = await views.list_runs(pages.server, simulation=name, limit=20)
        runs.rows = components.run_rows(listed)

    await refresh()
    ui.link("Every run of this simulation", f"/runs?simulation={name}")
    return refresh


def _versions(found: schemas.SimulationDetail) -> None:
    ui.label(_EXPLAINED)
    rows = [
        {
            "version": one.version,
            "link": f"/sims/{found.name}?version={one.version}",
            "name": f"Version {one.number}" + (", current" if one.is_current else ""),
            "status": one.parse_status,
            "detected_at": components.ago(one.detected_at),
            "detected_at_full": f"{components.when(one.detected_at)} UTC",
        }
        for one in found.versions
    ]
    columns = {
        "name": "Version",
        "status": "Status",
        "detected_at": "First seen",
        "version": "Content id",
    }
    components.table(columns, rows, "version", link="name")


async def _files(pages: Pages, found: schemas.SimulationDetail) -> None:
    languages = {"py": "python", "yaml": "yaml"}

    async def read(path: str) -> None:
        with components.told():
            text = await views.read_file(pages.server, found.name, path, found.version)
            shown.clear()
            with shown:
                language = languages.get(path.rpartition(".")[2], "text")
                if len(text) > _MOST_SHOWN:
                    ui.label(
                        f"The first {_MOST_SHOWN:,} of {len(text):,} characters."
                    ).classes("df-soft")
                ui.code(text[:_MOST_SHOWN], language=language).classes("w-full")

    async def show(event: events.ValueChangeEventArguments) -> None:
        await read(event.value)

    if len(found.files) > 1:
        ui.select(
            found.files, value=found.entry_file, label="File", on_change=show
        ).classes("w-72")
    shown = ui.column().classes("w-full")
    await read(found.entry_file)
