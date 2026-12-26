"""An AI agent that calls the MCP tools of a server over HTTP, for the tests here."""

import asyncio
import contextlib
import threading
import time

import httpx2
import uvicorn
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

from server_caller import LOGIN


class Agent:
    """Calls the tools of a server at an address, each call with a client of its own."""

    def __init__(self, address, login=LOGIN):
        self._address, self._login = address, login

    def _with_client(self, work):
        async def main():
            async with httpx2.AsyncClient(auth=self._login, timeout=30) as web:
                transport = streamable_http_client(self._address, http_client=web)
                async with Client(transport) as client:
                    return await work(client)

        return asyncio.run(main())

    def tools(self):
        return self._with_client(lambda client: client.list_tools()).tools

    def answer(self, tool, **given):
        return self._with_client(lambda client: client.call_tool(tool, given))

    def __call__(self, tool, **given):
        found = self.answer(tool, **given)
        assert not found.is_error, found.content[0].text
        content = found.structured_content
        return content["result"] if set(content) == {"result"} else content

    def refused(self, tool, **given):
        found = self.answer(tool, **given)
        assert found.is_error, found.structured_content
        return found.content[0].text


class Token(httpx2.Auth):
    """The token of an evaluation, as a login."""

    def __init__(self, token):
        self._token = token

    def auth_flow(self, request):
        request.headers["Authorization"] = f"Bearer {self._token}"
        yield request


@contextlib.contextmanager
def at_a_port(app):
    """Serves an app at a port of its own, because the SDK's client needs a real one."""
    web = uvicorn.Server(uvicorn.Config(app, port=0, log_config=None))
    thread = threading.Thread(target=web.run)
    thread.start()
    end = time.monotonic() + 30
    try:
        while not web.started:
            assert thread.is_alive() and time.monotonic() < end
            time.sleep(0.02)
        port = web.servers[0].sockets[0].getsockname()[1]
        yield f"http://127.0.0.1:{port}"
    finally:
        web.should_exit = True
        thread.join(60)
