"""The login page."""

from typing import Any

from fastapi.responses import RedirectResponse
from nicegui import ui

from desflow.server.ui.layout import Pages


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """

    @pages.router.page("/login", title="Log in | desflow")
    async def login(back: str = "/") -> Any:
        target = back if _is_path(back) else "/"
        if pages.signed_in():
            return RedirectResponse(target)

        def sign_in() -> None:
            if pages.sign_in(user.value, password.value):
                ui.navigate.to(target)
            else:
                ui.notify("The user name or the password is wrong", type="negative")

        with ui.card().classes("mx-auto mt-24 w-80"):
            ui.label("desflow").classes("text-xl font-bold")
            user = ui.input("User name").classes("w-full")
            password = ui.input("Password", password=True).classes("w-full")
            password.on("keydown.enter", sign_in)
            ui.button("Log in", on_click=sign_in).classes("w-full")
        return None


def _is_path(back: str) -> bool:
    """Whether an address is a path of this server, so a link to the login cannot send
    the user elsewhere. A browser reads a backslash as a slash and leaves out a tab or
    a line end."""
    plain = back.isprintable() and "\\" not in back
    return plain and back.startswith("/") and not back.startswith("//")
