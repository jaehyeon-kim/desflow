"""The routes of the simulations and their versions."""

from typing import Annotated, Any, Dict, List, Optional

from fastapi import APIRouter, Depends, File, UploadFile
from fastapi.responses import PlainTextResponse

from desflow.server import schemas, services, views
from desflow.server.auth import get_server
from desflow.server.context import Server
from desflow.server.errors import Invalid

router = APIRouter(prefix="/sims", tags=["simulations"])
Running = Annotated[Server, Depends(get_server)]


@router.get("")
async def list_simulations(
    server: Running, include_deleted: bool = False
) -> schemas.SimulationList:
    """Every simulation, and the folders in the storage that are none."""
    return await views.list_simulations(server, include_deleted)


@router.get("/{name}")
async def get_simulation(
    server: Running, name: str, version: Optional[str] = None
) -> schemas.SimulationDetail:
    """A simulation with its current version, or the one asked for."""
    return await views.get_simulation(server, name, version)


@router.get("/{name}/graph")
async def get_graph(
    server: Running, name: str, version: Optional[str] = None
) -> Dict[str, Any]:
    """The graph of a version, with the fields of `desflow explain --json`, and a
    `summary` of its estimates in a sentence. Its reasons leave out the advice to run
    the command with `--verify`."""
    return await views.get_graph(server, name, version)


@router.get("/{name}/files/{path:path}", response_class=PlainTextResponse)
async def read_file(
    server: Running, name: str, path: str, version: Optional[str] = None
) -> str:
    """The text of one file of a version."""
    return await views.read_file(server, name, path, version)


@router.put("/{name}", status_code=202)
async def upload(
    server: Running, name: str, files: Annotated[List[UploadFile], File()]
) -> schemas.Uploaded:
    """Replaces a simulation's files, or makes the simulation. Each file's name is its
    path in the folder, and one is `main.yaml` or `main.py`. A single YAML or Python
    file can have any name, and is stored under that one. The version is then read; ask
    for the simulation until its `parse_status` is no longer `pending`."""
    content: Dict[str, bytes] = {}
    for file in files:
        path = file.filename or ""
        if path in content:
            raise Invalid(f"the file {path!r} was sent twice")
        content[path] = await file.read()
    return await services.upload_simulation(server, name, content)


@router.post("/examples/packers", status_code=202)
async def add_example(server: Running) -> schemas.Uploaded:
    """Adds the example simulation `packers`, to try the server with. The status is 409
    when there is a simulation with that name."""
    return await services.add_example(server)


@router.delete("/{name}", status_code=204)
async def delete_simulation(server: Running, name: str) -> None:
    """Deletes a simulation's files and disables its schedules. Its runs stay."""
    await services.delete_simulation(server, name)
