"""The routes of the schedules."""

from typing import Annotated, List

from fastapi import APIRouter, Depends

from desflow.server import auth, schemas, services, views
from desflow.server.auth import get_server
from desflow.server.context import Server

router = APIRouter(prefix="/schedules", tags=["schedules"])
Running = Annotated[Server, Depends(get_server)]


@router.get("")
async def list_schedules(server: Running) -> List[schemas.ScheduleDetail]:
    """Every schedule by name, with its next due time and its last run."""
    return await views.list_schedules(server)


@router.get("/{schedule_id}")
async def get_schedule(server: Running, schedule_id: int) -> schemas.ScheduleDetail:
    """One schedule."""
    return await views.get_schedule(server, schedule_id)


@router.post("", status_code=201)
async def create_schedule(
    server: Running, request: schemas.ScheduleRequest
) -> schemas.ScheduleDetail:
    """Adds a schedule, which starts runs at the times its cron expression names."""
    request.actor = auth.actor(server.settings, request.actor)
    return await services.create_schedule(server, request)


@router.patch("/{schedule_id}")
async def change_schedule(
    server: Running, schedule_id: int, change: schemas.ScheduleChange
) -> schemas.ScheduleDetail:
    """Changes the given fields of a schedule. When it is enabled, or its `cron` or
    `timezone` changes, its next due time is found from now, so enabling a schedule
    starts no run it missed while it was disabled."""
    return await services.change_schedule(server, schedule_id, change)


@router.delete("/{schedule_id}", status_code=204)
async def delete_schedule(server: Running, schedule_id: int) -> None:
    """Deletes a schedule and cancels its queued runs. Its active runs go on."""
    await services.delete_schedule(server, schedule_id)
