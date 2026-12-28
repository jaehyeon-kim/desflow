"""Who may use the server, by the method `DESFLOW_AUTH` names."""

import asyncio
import base64
import secrets
from typing import Annotated, Optional
from urllib.parse import urlsplit

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from desflow.server.config import Settings
from desflow.server.context import Server

# Set in the scope of a request to the REST API that comes from a page of a site in
# DESFLOW_ALLOWED_ORIGINS
ALLOWED_SITE = "desflow.allowed_site"

# What a request without the login is answered with, and the header that asks for it
NO_LOGIN = "a user name and password are needed"
ASK_LOGIN = {"WWW-Authenticate": "Basic"}
# How many seconds the answer to a wrong login takes
WRONG_LOGIN_WAIT = 0.5


class _Basic(HTTPBasic):
    """Reads the login, and counts a header it cannot read as no login. FastAPI's own
    would answer 401, also on the route that needs none."""

    async def __call__(  # type: ignore[override]
        self, request: Request
    ) -> Optional[HTTPBasicCredentials]:
        """The login of a request, or None."""
        return login_of(request)


def login_of(request: Request) -> Optional[HTTPBasicCredentials]:
    """The HTTP Basic login in the header of a request, or None.

    Args:
        request: The request.
    """
    scheme, _, data = request.headers.get("Authorization", "").partition(" ")
    if scheme.lower() != "basic":
        return None
    try:
        text = base64.b64decode(data, validate=True).decode()
    except ValueError:
        return None
    user, colon, password = text.partition(":")
    if not colon:
        return None
    return HTTPBasicCredentials(username=user, password=password)


read_login = _Basic(scheme_name="Login", auto_error=False)
Credentials = Annotated[Optional[HTTPBasicCredentials], Depends(read_login)]


def is_login(settings: Settings, user: str, password: str) -> bool:
    """Whether a user name and a password are the server's login.

    Args:
        settings: The server's settings.
        user: The user name.
        password: The password.
    """
    # Both are compared in full, so the time taken says nothing about either
    same_user = secrets.compare_digest(user.encode(), settings.user.encode())
    same_password = secrets.compare_digest(
        password.encode(), settings.password.encode()
    )
    return same_user and same_password


def signed_in(settings: Settings, credentials: Credentials) -> bool:
    """Whether a request may see everything.

    Args:
        settings: The server's settings.
        credentials: Its HTTP Basic login, or None.
    """
    if settings.auth == "none":
        return True
    return credentials is not None and is_login(
        settings, credentials.username, credentials.password
    )


async def may_enter(settings: Settings, credentials: Credentials) -> bool:
    """Whether a request may see everything. A wrong login is answered after a moment,
    which slows down a program that tries passwords.

    Args:
        settings: The server's settings.
        credentials: Its HTTP Basic login, or None.
    """
    if signed_in(settings, credentials):
        return True
    if credentials is not None:
        await asyncio.sleep(WRONG_LOGIN_WAIT)
    return False


def get_server(request: Request) -> Server:
    """The running server, for a route.

    Args:
        request: The request.
    """
    return request.app.state.server


async def require_login(
    request: Request,
    server: Annotated[Server, Depends(get_server)],
    credentials: Credentials,
) -> None:
    """Refuses a request without the login, and a change that another web site makes
    through the user's browser.

    Args:
        request: The request.
        server: The server.
        credentials: Its HTTP Basic login, or None.

    Raises:
        HTTPException: With the status 401 or 403.
    """
    if not await may_enter(server.settings, credentials):
        raise HTTPException(401, NO_LOGIN, ASK_LOGIN)
    refuse_other_sites(request)


def refuse_other_sites(request: Request) -> None:
    """Refuses a change that another web site makes through the user's browser.

    Args:
        request: The request.

    Raises:
        HTTPException: With the status 403.
    """
    if request.method not in ("GET", "HEAD") and _from_elsewhere(request):
        raise HTTPException(403, "a page of another web site cannot make changes")


def _from_elsewhere(request: Request) -> bool:
    """Whether a page of another address sends a request. A caller that is no browser
    sends neither header."""
    if request.scope.get(ALLOWED_SITE):
        return False
    site = request.headers.get("sec-fetch-site")
    if site is not None:
        return site not in ("same-origin", "none")
    # A browser leaves the first header out for a server at another address than this
    # machine's that speaks HTTP
    origin = request.headers.get("origin")
    return origin is not None and urlsplit(origin).netloc != request.headers.get("host")


def actor(settings: Settings, given: Optional[str]) -> Optional[str]:
    """Who a run or a change is recorded for: the login's user, or with no login the
    name the caller gives.

    Args:
        settings: The server's settings.
        given: The name in the request, or None.
    """
    return given if settings.auth == "none" else settings.user
