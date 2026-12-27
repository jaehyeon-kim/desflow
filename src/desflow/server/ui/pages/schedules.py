"""The page of the schedules."""

from typing import Any, Dict, Optional, Tuple

from nicegui import events, ui

from desflow.server import schemas, services, views
from desflow.server.errors import Invalid
from desflow.server.ui import components
from desflow.server.ui.layout import Pages

_COLUMNS = {
    "name": "Name",
    "simulation": "Simulation",
    "cron": "Cron",
    "timezone": "Time zone",
    "next_run_at": "Next run",
    "last_run": "Last run",
    "last_error": "Error",
    "enabled": "Enabled",
    "actions": "",
}
_NEWEST = "the current version"


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/schedules", "Schedules")
    async def schedules() -> None:
        with ui.element("div").classes("df-head"):
            ui.label("Schedules").classes("df-title").props("role=heading")
            with ui.element("div").classes("df-actions"):
                ui.button("New schedule", on_click=lambda: edit(None))
        table = components.table(
            _COLUMNS, [], "schedule_id", empty="No simulation has a schedule yet"
        )
        table.add_slot(
            "body-cell-last_run",
            '<q-td :props="props"><a v-if="props.value" :href="props.row.link" '
            'class="nicegui-link">{{ props.value }}</a></q-td>',
        )
        table.add_slot(
            "body-cell-enabled",
            '<q-td :props="props"><q-toggle dense :model-value="props.value" '
            "@update:model-value=\"$parent.$emit('switch', props.row)\" /></q-td>",
        )
        table.add_slot(
            "body-cell-actions",
            '<q-td :props="props" class="text-right"><q-btn dense unelevated no-caps '
            'class="df-quiet" label="Edit" '
            "@click=\"$parent.$emit('edit', props.row.schedule_id)\" />"
            '<q-btn dense unelevated no-caps class="df-quiet q-ml-sm" label="Delete" '
            "@click=\"$parent.$emit('delete', props.row)\" /></q-td>",
        )

        async def refresh() -> None:
            table.rows = [_row(one) for one in await views.list_schedules(server)]

        async def edit(schedule_id: Optional[int]) -> None:
            with components.told():
                found = None
                if schedule_id is not None:
                    found = await views.get_schedule(server, schedule_id)
                form = _Form(pages, found, refresh)
                await form.open()

        async def switch(event: events.GenericEventArguments) -> None:
            with components.told():
                change = schemas.ScheduleChange(enabled=not event.args["enabled"])
                await services.change_schedule(
                    server, event.args["schedule_id"], change
                )
            await refresh()

        async def delete(event: events.GenericEventArguments) -> None:
            with ui.dialog() as dialog, ui.card().classes("df-dialog"):
                ui.label(
                    f"Delete the schedule {event.args['name']}? Its queued runs are "
                    f"cancelled, and its runs stay in the list."
                )
                with ui.element("div").classes("df-actions"):
                    ui.button(
                        "Delete it",
                        on_click=lambda: dialog.submit(True),
                        color="negative",
                    )
                    ui.button("Keep it", on_click=lambda: dialog.submit(False)).classes(
                        "df-quiet"
                    )
            agreed = await dialog
            dialog.delete()
            if agreed:
                with components.told():
                    await services.delete_schedule(server, event.args["schedule_id"])
                await refresh()

        table.on("edit", lambda event: edit(event.args))
        table.on("switch", switch)
        table.on("delete", delete)
        await refresh()
        ui.timer(2.0, refresh)


def _row(one: schemas.ScheduleDetail) -> Dict[str, Any]:
    last = one.last_run
    return {
        "schedule_id": one.schedule_id,
        "name": one.name,
        "simulation": one.simulation,
        "cron": one.cron,
        "timezone": one.timezone,
        "next_run_at": components.ago(one.next_run_at),
        "next_run_at_full": components.exact(one.next_run_at),
        "last_run": last
        and f"{components.STATUSES[last.status][0]} {components.ago(last.started_at)}",
        "link": last and f"/runs/{last.run_id}",
        "last_error": one.last_error,
        "enabled": one.enabled,
    }


class _Form:
    """The dialog that makes or changes a schedule."""

    def __init__(
        self, pages: Pages, schedule: Optional[schemas.ScheduleDetail], done: Any
    ):
        self._pages = pages
        self._schedule = schedule
        self._done = done
        self._params: Optional[components.ParamInputs] = None
        # The simulation and version asked for, and those whose parameters are shown
        self._wanted: Optional[Tuple[str, Optional[str]]] = None
        self._shown: Optional[Tuple[str, Optional[str]]] = None

    async def open(self) -> None:
        """Shows the dialog."""
        server, held = self._pages.server, self._schedule
        found = await views.list_simulations(server)
        names = [one.name for one in found.sims]
        if held is not None and held.simulation not in names:
            names.append(held.simulation)
        with (
            ui.dialog().props("position=right full-height") as self._dialog,
            ui.card().classes("df-side"),
        ):
            title = "New schedule" if held is None else f"Schedule {held.name}"
            ui.label(title).classes("df-heading")
            # A closed dialog would otherwise stay in the page, one for each Edit
            self._dialog.on_value_change(
                lambda change: None if change.value else self._dialog.delete()
            )
            self._fields: Dict[str, Any] = {
                "name": ui.input("Name"),
                "simulation": ui.select(names, label="Simulation"),
                "version": ui.select(
                    {_NEWEST: _NEWEST}, value=_NEWEST, label="Version"
                ),
                "cron": ui.input("Cron", placeholder="0 9 * * 1-5"),
                "timezone": ui.input("Time zone", value="UTC"),
                "overlap": ui.select(
                    ["skip", "allow", "replace"],
                    value="skip",
                    label="When its last run is still active",
                ),
                "catchup": ui.select(
                    ["none", "latest", "all"],
                    value="latest",
                    label="Runs missed while the server was stopped",
                ),
                "max_catchup": ui.number(
                    "Missed runs at most", value=10, precision=0, min=1, max=1000
                ),
                "until": ui.number("Until, in simulation seconds"),
                "factor": ui.number("Real seconds for each simulation second"),
                "seed": ui.number("Seed", precision=0),
                "logical_start_time": ui.input(
                    "Logical start time", placeholder="the scheduled time"
                ),
                "go_live_at": ui.input("Go live at"),
            }
            for field in self._fields.values():
                field.classes("w-full").props("dense")
            self._values = ui.column().classes("w-full")
            with ui.element("div").classes("df-actions"):
                ui.button("Save", on_click=self._save)
                ui.button("Cancel", on_click=self._dialog.close).classes("df-quiet")
        if held is not None:
            for name, field in self._fields.items():
                if name != "version":
                    field.value = getattr(held, name)
            await self._show(held.version)
        # After the first values, which would otherwise show the form a second time
        self._fields["simulation"].on_value_change(lambda: self._show(None))
        self._fields["version"].on_value_change(self._version_changed)
        self._dialog.open()

    async def _version_changed(self) -> None:
        version = self._fields["version"].value
        await self._show(None if version == _NEWEST else version)

    async def _show(self, version: Optional[str]) -> None:
        """Shows a version of the chosen simulation: the versions beside it, and its
        parameters."""
        name = self._fields["simulation"].value
        self._wanted = wanted = (name, version)
        found = await views.get_simulation(self._pages.server, name, version)
        if self._wanted != wanted:
            return  # another was chosen since
        usable = {
            one.version: f"Version {one.number}"
            for one in found.versions
            if one.parse_status == "ok" or one.version == version
        }
        self._fields["version"].set_options(
            {_NEWEST: _NEWEST, **usable}, value=version or _NEWEST
        )
        self._values.clear()
        with self._values:
            ui.label("Parameters").classes("df-heading")
            self._params = components.ParamInputs(found.registry_paths)
            if self._schedule is not None and self._schedule.simulation == name:
                left_out = self._params.fill(self._schedule.params)
                if left_out:
                    ui.label(
                        "This version does not have these parameters of the schedule, "
                        f"and Save drops them: {', '.join(left_out)}"
                    ).classes("text-negative")
        self._shown = wanted

    async def _save(self) -> None:
        server, held = self._pages.server, self._schedule
        with components.told():
            if self._shown != self._wanted:
                raise Invalid(
                    "the parameters of the chosen simulation are still being read; "
                    "save again in a moment"
                )
            given = {name: field.value for name, field in self._fields.items()}
            for name in ("logical_start_time", "go_live_at"):
                given[name] = given[name] or None
            for name in ("seed", "max_catchup"):
                given[name] = None if given[name] is None else int(given[name])
            if given["version"] == _NEWEST:
                given["version"] = None
            given["params"] = self._params.values() if self._params else {}
            if held is None:
                request = schemas.ScheduleRequest(**given, actor=self._pages.actor)
                await services.create_schedule(server, request)
            else:
                change = schemas.ScheduleChange(**given)
                await services.change_schedule(server, held.schedule_id, change)
            await self._done()
            self._dialog.close()
