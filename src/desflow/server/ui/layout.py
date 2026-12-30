"""What every page has: the login check, the menu and the message that a part of the
server does not work."""

import asyncio
import functools
import hashlib
import hmac
from typing import Any, Awaitable, Callable, Mapping, Optional
from urllib.parse import quote

from fastapi.responses import RedirectResponse
from nicegui import APIRouter, app, ui

from desflow.server import auth, config, views
from desflow.server.context import Server
from desflow.server.errors import NotFound
from desflow.server.ui import theme

LINKS = {
    "Overview": "/",
    "Simulations": "/sims",
    "Runs": "/runs",
    "Schedules": "/schedules",
    "Secrets": "/secrets",
}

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
        """Adds a page behind the login, beside the menu.

        Args:
            path: Its path.
            title: Its title in the browser.
        """

        def add(build: Build) -> Build:
            @functools.wraps(build)
            async def shown(*args: Any, **given: Any) -> Any:
                if not self.signed_in():
                    request = ui.context.client.request
                    await auth.may_enter(self.server.settings, auth.login_of(request))
                    url = request.url
                    back = f"{url.path}?{url.query}" if url.query else url.path
                    return RedirectResponse(f"/login?back={quote(back, safe='')}")
                with ui.element("div").classes("df-app"):
                    self._menu(path)
                    with (
                        ui.element("main").classes("df-main"),
                        ui.element("div").classes("df-page"),
                    ):
                        watch_health = self._warning()
                        try:
                            await build(*args, **given)
                        except NotFound as exc:
                            ui.label(f"Not found: {exc}").classes("df-heading")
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
        """Whether this browser has logged in, or a proxy sends the login for it."""
        if self._needs_no_login():
            return True
        return hmac.compare_digest(app.storage.user.get("login", ""), self._proof())

    def _needs_no_login(self) -> bool:
        """Whether the page was asked for with the login in its header, as a proxy with
        single sign-on does, or the server has no login."""
        request = ui.context.client.request
        login = auth.login_of(request) if request is not None else None
        return auth.signed_in(self.server.settings, login)

    async def sign_in(self, user: str, password: str) -> bool:
        """Logs this browser in, or gives False when the login is wrong.

        Args:
            user: The user name.
            password: The password.
        """
        if not auth.is_login(self.server.settings, user, password):
            await asyncio.sleep(config.WRONG_LOGIN_WAIT)
            return False
        app.storage.user["login"] = self._proof()
        return True

    def _proof(self) -> str:
        settings = self.server.settings
        return _kept_login(settings.user, settings.password, self._secret)

    def _menu(self, path: str) -> None:
        """The menu, with the link of the open page marked."""
        dark = theme.use_theme()
        with ui.element("nav").classes("df-menu").props('aria-label="Main"'):
            brand()
            for name, target in LINKS.items():
                link = ui.link(name, target)
                if _is_part_of(path, target):
                    link.props('aria-current="page"')
            ui.element("div").classes("df-gap")
            theme.theme_choice(dark)
            if not self._needs_no_login():

                def sign_out() -> None:
                    app.storage.user.pop("login", None)
                    ui.navigate.to("/login")

                ui.button("Log out", on_click=sign_out).props("flat align=left")

    def _warning(self) -> Callable[[], Awaitable[None]]:
        """The warning that a part of the server does not work, and what refreshes it."""
        warning = ui.label().classes("df-notice df-bad").props("role=alert")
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


def brand() -> None:
    """The logo and the name."""
    with ui.element("div").classes("df-brand"):
        ui.html(theme.LOGO, sanitize=False)
        ui.label("desflow")


def _is_part_of(path: str, target: str) -> bool:
    """Whether a page belongs to a link of the menu."""
    return path == target if target == "/" else path.startswith(target)


def crumbs(links: Mapping[str, str], here: str) -> None:
    """The way to a page, above its title.

    Args:
        links: The address of each page above it, by its name.
        here: The name of the page.
    """
    with ui.element("nav").classes("df-crumb").props('aria-label="Breadcrumb"'):
        for name, target in links.items():
            ui.link(name, target)
            ui.label("/").props("aria-hidden=true")
        ui.label(here)
