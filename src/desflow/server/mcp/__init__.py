"""The MCP endpoints of the server, which need the `mcp` extra: `/mcp`, with the tools that
find, run and change simulations, and `/evaluations/{id}/mcp`, with those of an AI agent
that is evaluated."""

import contextlib
from typing import Any, AsyncIterator, List, Optional

from fastapi import FastAPI, HTTPException, Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from desflow.server import auth, evaluations
from desflow.server.context import Server

PATH = "/mcp"
EVALUATION_PATH = "/evaluations/{evaluation_id}/mcp"
_NOT_INSTALLED = (
    "the MCP tools need the mcp extra. Install it with "
    "pip install 'desflow[server,mcp]', and start the server again"
)


class Endpoint:
    """An endpoint behind a login. FastAPI's login belongs to the routers of the API, so
    it does not cover a route of another app.

    Args:
        server: The server.
    """

    path = PATH

    def __init__(self, server: Server):
        self._server = server
        self._app: Any = None
        self._sessions: Any = None
        try:
            # The SDK also cannot be imported beside a Pydantic that is too old for it
            import mcp.server.mcpserver  # noqa: F401
            from mcp.server.transport_security import TransportSecuritySettings
        except ImportError:
            return
        tools = self._tools()
        self._app = tools.streamable_http_app(
            streamable_http_path=self.path,
            stateless_http=True,
            # `create_app` and `_check` look at the host and the origin
            transport_security=TransportSecuritySettings(
                enable_dns_rebinding_protection=False
            ),
        )
        self._sessions = tools.session_manager

    def _tools(self) -> Any:
        """The MCP server with its tools."""
        from desflow.server.mcp.tools import make_server

        return make_server(self._server)

    async def _check(self, request: Request) -> None:
        """Refuses a request that may not use the tools."""
        login = await auth.read_login(request)
        await auth.require_login(request, self._server, login)

    @contextlib.asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        """Answers requests until the server stops. An app inside another does not get
        the start of the outer one."""
        if self._sessions is None:
            yield
            return
        async with self._sessions.run():
            yield

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Answers a request, once its login has been checked."""
        refused = await self._refusal(Request(scope))
        await (refused or self._app)(scope, receive, send)

    async def _refusal(self, request: Request) -> Optional[JSONResponse]:
        try:
            await self._check(request)
        except HTTPException as exc:
            return JSONResponse({"detail": exc.detail}, exc.status_code, exc.headers)
        if self._app is None:
            return JSONResponse({"detail": _NOT_INSTALLED}, 404)
        return None


class EvaluationEndpoint(Endpoint):
    """The endpoint of every evaluation. The token of one opens only its own address, and
    the login of the server opens none."""

    path = EVALUATION_PATH

    def _tools(self) -> Any:
        from desflow.server.mcp.evaluation_tools import make_server

        return make_server(self._server)

    async def _check(self, request: Request) -> None:
        scheme, _, token = request.headers.get("Authorization", "").partition(" ")
        evaluation_id = request.path_params["evaluation_id"]
        if scheme.lower() != "bearer" or not await evaluations.token_opens(
            self._server, evaluation_id, token.strip()
        ):
            raise HTTPException(
                401,
                "the token of this evaluation is needed",
                {"WWW-Authenticate": "Bearer"},
            )
        auth.refuse_other_sites(request)


def make_endpoints(server: Server) -> List[Endpoint]:
    """The endpoints of a server.

    Args:
        server: The server.
    """
    return [Endpoint(server), EvaluationEndpoint(server)]


def add_mcp(app: FastAPI, endpoints: List[Endpoint]) -> None:
    """Adds the endpoints to the app, before the pages, which take every other address.

    Args:
        app: The app.
        endpoints: The endpoints.
    """
    for one in endpoints:
        app.router.routes.append(Route(one.path, one, include_in_schema=False))


@contextlib.asynccontextmanager
async def running(endpoints: List[Endpoint]) -> AsyncIterator[None]:
    """Lets every endpoint answer requests until the server stops.

    Args:
        endpoints: The endpoints.
    """
    async with contextlib.AsyncExitStack() as stack:
        for one in endpoints:
            await stack.enter_async_context(one.running())
        yield
