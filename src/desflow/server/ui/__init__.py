"""The browser pages. They show what the API gives and call the same services and views,
without a request between them."""

import os
from secrets import token_hex

from fastapi import FastAPI

from desflow.server.config import own_file


def add_ui(app: FastAPI) -> None:
    """Adds the pages to the server's app.

    Args:
        app: The app `create_app` made.
    """
    server = app.state.server
    folder = server.settings.work_dir / "ui"
    folder.mkdir(parents=True, exist_ok=True)
    # NiceGUI reads it when it is imported, which this function therefore does
    os.environ["NICEGUI_STORAGE_PATH"] = str(folder)
    from nicegui import app as pages_app
    from nicegui import ui

    from desflow.server.ui.layout import Pages
    from desflow.server.ui.theme import FAVICON, add_theme
    from desflow.server.ui.pages import (
        login,
        overview,
        run,
        runs,
        schedules,
        secrets,
        simulation,
        simulations,
    )

    # What the login's cookie is signed with
    secret = own_file(server.settings.work_dir / "ui-secret", lambda: token_hex(32))
    pages = Pages(server, secret)
    for module in (
        *(login, overview, simulations, simulation),
        *(runs, run, schedules, secrets),
    ):
        module.add(pages)
    pages_app.include_router(pages.router)
    add_theme()
    ui.run_with(
        app,
        title="desflow",
        favicon=FAVICON,
        dark=None,
        storage_secret=secret,
        show_welcome_message=False,
    )
