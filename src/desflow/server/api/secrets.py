"""The routes of the secrets."""

from typing import Annotated

from fastapi import APIRouter, Depends

from desflow.server import auth, schemas, services, views
from desflow.server.auth import get_server
from desflow.server.context import Server

router = APIRouter(prefix="/secrets", tags=["secrets"])
Running = Annotated[Server, Depends(get_server)]


@router.get("")
async def list_secrets(server: Running) -> schemas.SecretList:
    """Every secret by name, without its value, and whether secrets can be changed
    here."""
    return await views.list_secrets(server)


@router.put("/{name}")
async def save_secret(
    server: Running, name: str, change: schemas.SecretChange
) -> schemas.SecretSaved:
    """Adds or replaces a secret. The runs that start from now on get it as the
    environment variable `name`, when their simulation is one of `simulations`. A
    simulation that could not be read is read again."""
    change.actor = auth.actor(server.settings, change.actor)
    return await services.save_secret(server, name, change)


@router.delete("/{name}", status_code=204)
async def delete_secret(server: Running, name: str) -> None:
    """Deletes a secret. A run that is active keeps the value it started with."""
    await services.delete_secret(server, name)
