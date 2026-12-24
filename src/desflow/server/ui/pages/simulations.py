"""The first page: every simulation."""

from typing import Any, Dict, List

from nicegui import events, ui

from desflow.server import schemas, services, views
from desflow.server.ui import components
from desflow.server.ui.layout import Pages


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/", "Simulations")
    async def simulations() -> None:
        with ui.row().classes("w-full items-baseline"):
            ui.label("Simulations").classes("text-2xl")
            ui.space()
            active = ui.label()
        table = components.table(
            {
                "name": "Name",
                "kind": "Kind",
                "sim_id": "sim_id",
                "version": "Version",
                "status": "Status",
                "error": "Error",
                "updated_at": "Updated (UTC)",
                "start": "",
            },
            [],
            "name",
            link="name",
        )
        table.add_slot(
            "body-cell-start",
            '<q-td :props="props"><q-btn dense flat color="primary" label="Start" '
            ":disable=\"props.row.status !== 'ok'\" "
            "@click=\"$parent.$emit('start', props.row.name)\" /></q-td>",
        )
        rejected = ui.column().classes("w-full gap-1")

        async def start(event: events.GenericEventArguments) -> None:
            request = schemas.RunRequest(simulation=event.args, actor=pages.actor)
            with components.told():
                run, _ = await services.start_run(server, request, "ui")
                ui.navigate.to(f"/runs/{run.run_id}")

        table.on("start", start)
        shown: List[schemas.RejectedFolder] = []

        async def refresh() -> None:
            found = await views.list_simulations(server)
            table.rows = [_row(simulation) for simulation in found.sims]
            health = await views.get_health(server)
            active.text = f"Active runs: {health.active_runs}"
            if found.rejected != shown:
                shown[:] = found.rejected
                rejected.clear()
                with rejected:
                    for folder in found.rejected:
                        ui.label(f"sims/{folder.folder} is not used: {folder.error}")

        await refresh()
        ui.timer(2.0, refresh)
        with ui.expansion("Upload a simulation", icon="upload").classes("w-full"):
            components.upload_form(pages)


def _row(simulation: schemas.SimulationSummary) -> Dict[str, Any]:
    return {
        "name": simulation.name,
        "link": f"/sims/{simulation.name}",
        "kind": simulation.kind,
        "sim_id": simulation.sim_id,
        "version": simulation.current_version,
        "status": simulation.parse_status,
        "error": simulation.parse_error,
        "updated_at": components.when(simulation.updated_at),
    }
