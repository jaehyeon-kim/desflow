"""What every page has: the login check, the header and the message that a part of the
server does not work."""

import functools
import hashlib
import hmac
from typing import Any, Awaitable, Callable, Optional
from urllib.parse import quote

from fastapi.responses import RedirectResponse
from nicegui import APIRouter, app, ui

from desflow.server import auth, views
from desflow.server.context import Server
from desflow.server.errors import NotFound

LINKS = {"Simulations": "/", "Runs": "/runs", "Schedules": "/schedules"}

Build = Callable[..., Awaitable[None]]

# How long a page may take to build: it may read files from slow storage
_BUILD_SECONDS = 60.0


@functools.lru_cache(maxsize=1)
def _kept_login(user: str, password: str, secret: str) -> str:
    """What the server keeps for a browser that logged in. It changes with the login, so
    a new password ends the logins made with the old one. scrypt is slow on purpose, so
    that the password cannot be guessed from it, and one login is worked out once."""
    login = f"{user}\n{password}".encode()
    return hashlib.scrypt(login, salt=secret.encode(), n=2**14, r=8, p=1).hex()


class Pages:
    """The pages of one server.

    Args:
        server: The server.
        secret: What the logins are made with, together with the password.

    Attributes:
        server: The server.
        router: The router the pages are added to.
    """

    def __init__(self, server: Server, secret: str):
        self.server = server
        self._secret = secret
        self.router = APIRouter()

    def page(self, path: str, title: str) -> Callable[[Build], Build]:
        """Adds a page behind the login, inside the header.

        Args:
            path: Its path.
            title: Its title in the browser.
        """

        def add(build: Build) -> Build:
            @functools.wraps(build)
            async def shown(*args: Any, **given: Any) -> Any:
                if not self.signed_in():
                    url = ui.context.client.request.url
                    back = f"{url.path}?{url.query}" if url.query else url.path
                    return RedirectResponse(f"/login?back={quote(back, safe='')}")
                watch_health = self._header()
                with ui.column().classes("w-full max-w-screen-xl mx-auto gap-4"):
                    try:
                        await build(*args, **given)
                    except NotFound as exc:
                        ui.label(f"Not found: {exc}").classes("text-lg")
                # Last, because NiceGUI sends a page as soon as it has a timer
                ui.timer(5.0, watch_health)
                return None

            self.router.page(
                path, title=f"{title} | desflow", response_timeout=_BUILD_SECONDS
            )(shown)
            return build

        return add

    @property
    def actor(self) -> Optional[str]:
        """Who the changes made on a page are recorded for."""
        return auth.actor(self.server.settings, None)

    def signed_in(self) -> bool:
        """Whether this browser has logged in."""
        if self.server.settings.auth == "none":
            return True
        return hmac.compare_digest(app.storage.user.get("login", ""), self._proof())

    def sign_in(self, user: str, password: str) -> bool:
        """Logs this browser in, or gives False when the login is wrong.

        Args:
            user: The user name.
            password: The password.
        """
        if not auth.is_login(self.server.settings, user, password):
            return False
        app.storage.user["login"] = self._proof()
        return True

    def _proof(self) -> str:
        settings = self.server.settings
        return _kept_login(settings.user, settings.password, self._secret)

    def _header(self) -> Callable[[], Awaitable[None]]:
        """Builds the header, and gives what refreshes its warning."""
        with ui.header().classes("items-center gap-6 py-2"):
            ui.label("desflow").classes("text-lg font-bold")
            for name, path in LINKS.items():
                ui.link(name, path).classes("text-white no-underline")
            ui.space()
            if self.server.settings.auth != "none":

                def sign_out() -> None:
                    app.storage.user.pop("login", None)
                    ui.navigate.to("/login")

                ui.button("Log out", on_click=sign_out).props("flat text-color=white")
        warning = ui.label().classes("w-full bg-red-100 text-red-900 p-2 rounded")
        warning.visible = False

        async def look() -> None:
            if not self.signed_in():  # logged out in another tab
                ui.navigate.to("/login")
                return
            health = await views.get_health(self.server)
            broken = [
                name
                for name, state in (
                    ("the database", health.db),
                    ("the storage folder", health.storage),
                )
                if state != "ok"
            ]
            problems = []
            if broken:
                problems.append(f"The server cannot reach {' and '.join(broken)}.")
            if health.scheduler.status != "ok":
                last = health.scheduler.last_pass_at
                since = f"since {last:%Y-%m-%d %H:%M:%S} UTC" if last else "yet"
                problems.append(
                    f"The scheduler has not run {since}, so schedules start no runs."
                )
            warning.text = " ".join(problems)
            warning.visible = bool(problems)

        return look
