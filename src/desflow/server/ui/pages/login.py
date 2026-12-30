"""The login page."""

from typing import Any

from fastapi.responses import RedirectResponse
from nicegui import ui

from desflow.server.ui import theme
from desflow.server.ui.layout import Pages, brand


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

        async def sign_in() -> None:
            if await pages.sign_in(user.value, password.value):
                ui.navigate.to(target)
            else:
                wrong.visible = True

        theme.use_theme()
        with ui.element("main").classes("df-login"), ui.element("div"):
            brand()
            ui.label("Run and schedule desflow simulations").classes("df-soft")
            user = ui.input("User name").props("autocomplete=username autofocus")
            password = ui.input("Password", password=True)
            password.props("autocomplete=current-password")
            password.on("keydown.enter", sign_in)
            wrong = ui.label("The user name or the password is wrong")
            wrong.classes("df-bad").props("role=alert")
            wrong.visible = False
            ui.button("Log in", on_click=sign_in)
            ui.label(
                "DESFLOW_USER and DESFLOW_PASSWORD set the login of this server."
            ).classes("df-soft df-small")
        return None


def _is_path(back: str) -> bool:
    """Whether an address is a path of this server, so a link to the login cannot send
    the user elsewhere. A browser reads a backslash as a slash and leaves out a tab or
    a line end."""
    plain = back.isprintable() and "\\" not in back
    return plain and back.startswith("/") and not back.startswith("//")
