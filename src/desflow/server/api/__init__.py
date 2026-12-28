"""The REST API, under `/api/v1`. Each route only passes its request to a service or a
view."""

from typing import Any, Dict, Tuple

from fastapi import APIRouter, Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import HTMLResponse, JSONResponse

from desflow.server.api import (
    evaluations,
    health,
    runs,
    schedules,
    secrets,
    simulations,
)
from desflow.server.auth import (
    ALLOWED_SITE,
    ASK_LOGIN,
    NO_LOGIN,
    login_of,
    may_enter,
    require_login,
)
from desflow.server.errors import Conflict, Invalid, NotFound, ServerError

PREFIX = "/api/v1"
_STATUS: Dict[type, int] = {NotFound: 404, Conflict: 409, Invalid: 422}


def add_api(app: FastAPI) -> None:
    """Adds the routes and the error answers to the app.

    Args:
        app: The app.
    """
    app.include_router(health.router, prefix=PREFIX)
    parts = (simulations, runs, schedules, secrets, evaluations)
    for router in (*(part.router for part in parts), _docs(app)):
        app.include_router(router, prefix=PREFIX, dependencies=[Depends(require_login)])
    app.add_middleware(_LoginFirst)
    app.add_middleware(_WithoutNul)
    app.add_exception_handler(ServerError, _refused)
    app.add_exception_handler(RequestValidationError, _malformed)


def _docs(app: FastAPI) -> APIRouter:
    """The description of the API and the page that shows it. FastAPI's own would
    answer without a login."""
    router = APIRouter(include_in_schema=False)

    @router.get("/openapi.json")
    def openapi() -> Dict[str, Any]:
        return app.openapi()

    @router.get("/docs")
    def docs() -> HTMLResponse:
        return get_swagger_ui_html(
            openapi_url=f"{PREFIX}/openapi.json", title="desflow API"
        )

    return router


class AllowedSites:
    """Lets the pages of some web sites use the REST API, and nothing else of the
    server. A browser asks the server first, without the login."""

    def __init__(self, app: Any, origins: Tuple[str, ...]):
        self._app = app
        self._origins = {origin.encode() for origin in origins}
        self._api = CORSMiddleware(
            app,
            allow_origins=origins,
            allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
            allow_headers=["Authorization"],
        )

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or not scope["path"].startswith(f"{PREFIX}/"):
            await self._app(scope, receive, send)
            return
        origin = dict(scope["headers"]).get(b"origin")
        allowed = {**scope, ALLOWED_SITE: origin in self._origins}
        await self._api(allowed, receive, send)


class _WithoutNul:
    """Answers an address with a NUL character, which no name has and PostgreSQL does
    not take. FastAPI's `middleware` decorator would also hold back the streams."""

    def __init__(self, app: Any):
        self._app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if "\0" in scope.get("path", "") or b"%00" in scope.get("query_string", b""):
            refused = JSONResponse({"detail": "an address holds no NUL character"}, 404)
            await refused(scope, receive, send)
        else:
            await self._app(scope, receive, send)


class _LoginFirst:
    """Answers a change without the login before its body is read. FastAPI reads the
    whole body before it asks `require_login`, so anyone could fill the memory."""

    def __init__(self, app: Any):
        self._app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if (
            scope["type"] == "http"
            and scope["path"].startswith(f"{PREFIX}/")
            and scope["method"] not in ("GET", "HEAD", "OPTIONS")
        ):
            request = Request(scope)
            settings = request.app.state.server.settings
            if not await may_enter(settings, login_of(request)):
                refused = JSONResponse({"detail": NO_LOGIN}, 401, ASK_LOGIN)
                await refused(scope, receive, send)
                return
        await self._app(scope, receive, send)


async def _refused(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse({"detail": str(exc)}, _STATUS.get(type(exc), 500))


async def _malformed(request: Request, exc: Exception) -> JSONResponse:
    """Says what is wrong with a request in one line, as every other error does."""
    assert isinstance(exc, RequestValidationError)
    problems = []
    for error in exc.errors():
        # The first part of the place is `body`, `query` or `path`
        place = ".".join(str(part) for part in error["loc"][1:])
        problems.append(f"{place}: {error['msg']}" if place else error["msg"])
    return JSONResponse({"detail": "; ".join(problems)}, 422)
