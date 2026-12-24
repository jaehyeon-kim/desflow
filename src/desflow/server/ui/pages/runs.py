"""The page that lists the runs."""

from typing import List, Optional

from nicegui import events, ui

from desflow.server import domain, services, views
from desflow.server.ui import components
from desflow.server.ui.layout import Pages

PAGE = 50


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/runs", "Runs")
    async def runs() -> None:
        ui.label("Runs").classes("text-2xl")
        # The last run of each page before this one
        before: List[Optional[str]] = [None]
        found = await views.list_simulations(server, include_deleted=True)

        async def first() -> None:
            before[:] = [None]
            await refresh()

        with ui.row().classes("items-center"):
            simulation = ui.select(
                {"": "every simulation", **{s.name: s.name for s in found.sims}},
                value="",
                label="Simulation",
                on_change=first,
            ).classes("w-64")
            names = ("active", *domain.ACTIVE, *domain.ENDED)
            status = ui.select(
                {"": "every status", **{name: name for name in names}},
                value="",
                label="Status",
                on_change=first,
            ).classes("w-48")
        table = components.table(
            {**components.RUN_COLUMNS, "stop": ""}, [], "run_id", link="run_id"
        )
        table.add_slot(
            "body-cell-stop",
            '<q-td :props="props"><q-btn v-if="props.row.stop" dense flat '
            'color="negative" label="Stop" '
            "@click=\"$parent.$emit('stop', props.row.run_id)\" /></q-td>",
        )

        async def stop(event: events.GenericEventArguments) -> None:
            with components.told():
                await services.stop_run(server, event.args)
            await refresh()

        table.on("stop", stop)

        async def refresh() -> None:
            listed = await views.list_runs(
                server,
                simulation.value or None,
                status.value or None,
                limit=PAGE,
                before=before[-1],
            )
            table.rows = [
                {**row, "stop": row["status"] in ("queued", "starting", "running")}
                for row in components.run_rows(listed)
            ]
            newer.enabled = len(before) > 1
            older.enabled = len(listed) == PAGE

        async def go_older() -> None:
            before.append(table.rows[-1]["run_id"])
            await refresh()

        async def go_newer() -> None:
            before.pop()
            await refresh()

        with ui.row():
            newer = ui.button("Newer", on_click=go_newer).props("flat")
            older = ui.button("Older", on_click=go_older).props("flat")
        await refresh()
        ui.timer(2.0, refresh)
