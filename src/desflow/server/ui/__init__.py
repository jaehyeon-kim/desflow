"""The browser pages. They show what the API gives and call the same services and views,
without a request between them."""

import os
import secrets
from pathlib import Path

from fastapi import FastAPI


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
        simulation,
        simulations,
    )

    secret = _secret(server.settings.work_dir / "ui-secret")
    pages = Pages(server, secret)
    for module in (login, overview, simulations, simulation, runs, run, schedules):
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


def _secret(path: Path) -> str:
    """What the login's cookie is signed with, made at the first start and readable
    only by the server's user."""
    if not path.exists() or not path.read_text():
        # Under another name first, so a server that is stopped here leaves no file
        # without a secret
        part = path.with_name(f"{path.name}.part")
        part.unlink(missing_ok=True)
        new = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with open(new, "w") as text:
            text.write(secrets.token_hex(32))
        part.replace(path)
    return path.read_text()
