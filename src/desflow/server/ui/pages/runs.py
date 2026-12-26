"""The page that lists the runs."""

from datetime import timedelta
from typing import Any, Dict, List, Optional

from nicegui import events, ui

from desflow.server import domain, services, views
from desflow.server.ui import components
from desflow.server.ui.layout import Pages

PAGE = 50
_TIMES = {0: "at any time", 1: "in the last 24 hours", 7: "in the last 7 days"}


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/runs", "Runs")
    async def runs(
        simulation: str = "",
        status: str = "",
        schedule: Optional[int] = None,
        days: int = 0,
    ) -> None:
        ui.label("Runs").classes("df-title").props("role=heading")
        # The last run of each page before this one
        before: List[Optional[str]] = [None]
        found = await views.list_simulations(server, include_deleted=True)
        schedules = await views.list_schedules(server)

        async def first() -> None:
            before[:] = [None]
            await refresh()

        names = [one.name for one in found.sims]
        statuses = {"active": "Active", "failed,lost": "Failed or lost"} | {
            name: components.STATUSES[name][0]
            for name in (*domain.ACTIVE, *domain.ENDED)
        }
        by_schedule: Dict[Any, str] = {one.schedule_id: one.name for one in schedules}
        with ui.element("div").classes("df-actions"):
            of = ui.select(
                {"": "every simulation", **{name: name for name in names}},
                value=simulation if simulation in names else "",
                label="Simulation",
                on_change=first,
            ).classes("w-56")
            state = ui.select(
                {"": "every status", **statuses},
                value=status if status in statuses else "",
                label="Status",
                on_change=first,
            ).classes("w-44")
            due = ui.select(
                {0: "with or without one", **by_schedule},
                value=schedule if schedule in by_schedule else 0,
                label="Schedule",
                on_change=first,
            ).classes("w-52")
            ended = ui.select(
                _TIMES,
                value=days if days in _TIMES else 0,
                label="Ended",
                on_change=first,
            ).classes("w-52")
        table = components.table(
            {**components.RUN_COLUMNS, "stop": ""},
            [],
            "run_id",
            link="name",
            empty="No run matches",
        )
        components.button_cell(table, "stop", "Stop", "stop", "props.row.stop")

        async def stop(event: events.GenericEventArguments) -> None:
            with components.told():
                await services.stop_run(server, event.args)
            await refresh()

        table.on("stop", stop)

        async def refresh() -> None:
            after = server.clock() - timedelta(days=ended.value)
            listed = await views.list_runs(
                server,
                of.value or None,
                state.value or None,
                due.value or None,
                limit=PAGE,
                before=before[-1],
                ended_after=after if ended.value else None,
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

        with ui.element("div").classes("df-actions"):
            newer = ui.button("Newer", on_click=go_newer).classes("df-quiet")
            older = ui.button("Older", on_click=go_older).classes("df-quiet")
        await refresh()
        ui.timer(2.0, refresh)
