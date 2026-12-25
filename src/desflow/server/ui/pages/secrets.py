"""The page of the secrets."""

from typing import Any, Dict, Optional

from nicegui import events, ui

from desflow.server import schemas, services, views
from desflow.server.ui import components
from desflow.server.ui.layout import Pages

_COLUMNS = {
    "name": "Name",
    "simulations": "Simulations",
    "updated_at": "Changed",
    "updated_by": "Changed by",
    "actions": "",
}


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/secrets", "Secrets")
    async def secrets() -> None:
        with ui.element("div").classes("df-head"):
            ui.label("Secrets").classes("df-title").props("role=heading")
            with ui.element("div").classes("df-actions"):
                button = ui.button("New secret", on_click=lambda: edit(None))
        ui.label(
            "A run gets the secrets of its simulation as environment variables. The "
            "pages never show a value, and a log shows *** in its place."
        ).classes("df-soft")
        note = ui.label().classes("df-notice")
        table = components.table(
            _COLUMNS, [], "name", empty="No simulation has a secret yet"
        )
        table.add_slot(
            "body-cell-actions",
            '<q-td :props="props" class="text-right"><template v-if="props.row.can">'
            '<q-btn dense unelevated no-caps class="df-quiet" label="Edit" '
            "@click=\"$parent.$emit('edit', props.row.name)\" />"
            '<q-btn dense unelevated no-caps class="df-quiet q-ml-sm" label="Delete" '
            "@click=\"$parent.$emit('delete', props.row.name)\" /></template></q-td>",
        )

        async def refresh() -> None:
            with components.told():
                found = await views.list_secrets(server)
                button.visible = found.can_change
                note.text = f"Secrets cannot be added here: {found.reason}."
                note.visible = not found.can_change
                table.rows = [_row(one, found.can_change) for one in found.secrets]

        async def edit(name: Optional[str]) -> None:
            with components.told():
                found = await views.list_secrets(server)
                held = next((one for one in found.secrets if one.name == name), None)
                await _open_form(pages, held, refresh)

        async def delete(event: events.GenericEventArguments) -> None:
            name = event.args
            with ui.dialog() as dialog, ui.card().classes("df-dialog"):
                ui.label(
                    f"Delete the secret {name}? Runs that start later do not get it, "
                    f"and its value cannot be read back."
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
                    await services.delete_secret(server, name)
                await refresh()

        table.on("edit", lambda event: edit(event.args))
        table.on("delete", delete)
        await refresh()


def _row(one: schemas.Secret, can_change: bool) -> Dict[str, Any]:
    return {
        "name": one.name,
        "simulations": ", ".join(one.simulations),
        "updated_at": components.ago(one.updated_at),
        "updated_at_full": components.exact(one.updated_at),
        "updated_by": one.updated_by,
        "can": can_change,
    }


async def _open_form(pages: Pages, held: Optional[schemas.Secret], done: Any) -> None:
    """Shows the dialog that adds or changes a secret."""
    server = pages.server
    known = {one.name for one in (await views.list_simulations(server)).sims}
    names = sorted(known | set(held.simulations if held else ()))
    with (
        ui.dialog().props("position=right full-height") as dialog,
        ui.card().classes("df-side"),
    ):
        title = "New secret" if held is None else f"Secret {held.name}"
        ui.label(title).classes("df-heading")
        dialog.on_value_change(lambda change: None if change.value else dialog.delete())
        name = ui.input("Name", placeholder="KAFKA_PASSWORD")
        if held is not None:
            name.value = held.name
            name.disable()
        label = "Value" if held is None else "New value, or empty to keep the old one"
        # Several lines, as a private key has. The page does not show it back
        value = ui.textarea(label).props("autocomplete=off spellcheck=false")
        chosen = ui.select(
            names,
            multiple=True,
            value=list(held.simulations) if held else [],
            label="Simulations",
            new_value_mode="add-unique",
        ).props("use-chips")
        for field in (name, value, chosen):
            field.classes("w-full").props("dense")

        async def save() -> None:
            with components.told():
                change = schemas.SecretChange(
                    value=value.value or None,
                    simulations=chosen.value,
                    actor=pages.actor,
                )
                saved = await services.save_secret(server, name.value or "", change)
                await done()
                dialog.close()
                if not saved.hidden:
                    ui.notify(
                        f"{saved.name} is saved. Its value is too short to be hidden "
                        f"in a log.",
                        type="warning",
                        close_button=True,
                    )

        with ui.element("div").classes("df-actions"):
            ui.button("Save", on_click=save)
            ui.button("Cancel", on_click=dialog.close).classes("df-quiet")
    dialog.open()
