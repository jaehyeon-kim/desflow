"""The route that says whether the server works. It is the only one that answers
without a login, with less detail."""

from typing import Annotated, Any, Dict

from fastapi import APIRouter, Depends, Response

from desflow.server import views
from desflow.server.auth import Credentials, get_server, may_enter
from desflow.server.context import Server

router = APIRouter(tags=["health"])


@router.get("/health")
async def health(
    response: Response,
    server: Annotated[Server, Depends(get_server)],
    credentials: Credentials,
) -> Dict[str, Any]:
    """Whether the server works. The status is 503 when a part of it does not. Without
    a login the answer holds only `status`."""
    found = await views.get_health(server)
    if not found.ok:
        response.status_code = 503
    if await may_enter(server.settings, credentials):
        return found.model_dump(mode="json")
    return {"status": "ok" if found.ok else "error"}
