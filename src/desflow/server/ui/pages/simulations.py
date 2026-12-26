"""The page of every simulation, and the table that the first page shows too."""

from typing import Any, Dict, List

from nicegui import events, ui

from desflow.server import schemas, services, views
from desflow.server.ui import components
from desflow.server.ui.layout import Pages

_COLUMNS = {
    "name": "Name",
    "status": "Status",
    "version": "Version",
    "recent": "Last runs",
    "next_run": "Next run",
}
_MORE = {"kind": "Kind", "sim_id": "sim_id", "updated_at": "Changed"}


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/sims", "Simulations")
    async def simulations() -> None:
        with ui.dialog() as dialog, ui.card().classes("df-dialog"):
            ui.label("Upload a simulation").classes("df-heading")
            components.upload_form(pages)
        with ui.element("div").classes("df-head"):
            ui.label("Simulations").classes("df-title").props("role=heading")
            with ui.element("div").classes("df-actions"):
                ui.button("Upload a simulation", on_click=dialog.open)
        table = SimulationTable(pages, more=True)
        rejected = ui.column().classes("w-full gap-1")
        shown: List[schemas.RejectedFolder] = []

        async def refresh() -> None:
            found = await views.list_simulations(server)
            table.show(found.sims)
            if found.rejected != shown:
                shown[:] = found.rejected
                rejected.clear()
                with rejected:
                    for folder in found.rejected:
                        ui.label(
                            f"sims/{folder.folder} is not used: {folder.error}"
                        ).classes("df-notice")

        await refresh()
        ui.timer(2.0, refresh)


class SimulationTable:
    """The simulations, each with its newest runs and a button that starts one.

    Args:
        pages: The pages.
        more: Whether the columns that few people need are shown too.
    """

    def __init__(self, pages: Pages, more: bool = False):
        columns = {**_COLUMNS, **(_MORE if more else {}), "start": ""}
        self.table = components.table(columns, [], "name", link="name")
        components.button_cell(
            self.table, "start", "Start a run", "start", "props.row.status === 'ok'"
        )

        async def start(event: events.GenericEventArguments) -> None:
            request = schemas.RunRequest(simulation=event.args, actor=pages.actor)
            with components.told():
                run, _ = await services.start_run(pages.server, request, "ui")
                ui.navigate.to(f"/runs/{run.run_id}")

        self.table.on("start", start)

    def show(self, simulations: List[schemas.SimulationSummary]) -> None:
        """Shows the simulations.

        Args:
            simulations: The simulations.
        """
        rows = [_row(simulation) for simulation in simulations]
        if rows != self.table.rows:
            self.table.rows = rows


def _row(simulation: schemas.SimulationSummary) -> Dict[str, Any]:
    return {
        "name": simulation.name,
        "link": f"/sims/{simulation.name}",
        "kind": simulation.kind,
        "sim_id": simulation.sim_id,
        "version": f"Version {simulation.version_number}",
        "status": simulation.parse_status,
        "error": simulation.parse_error,
        "recent": components.recent_marks(simulation.recent_runs, simulation.name),
        "next_run": components.ago(simulation.next_run_at),
        "next_run_full": components.exact(simulation.next_run_at),
        "updated_at": components.ago(simulation.updated_at),
        "updated_at_full": f"{components.when(simulation.updated_at)} UTC",
    }
