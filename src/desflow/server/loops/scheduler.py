"""Starts the runs of the schedules that are due."""

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from desflow.server import repositories, services
from desflow.server.context import Server
from desflow.server.cron import check_zone, last_due, next_due
from desflow.server.db import UnitOfWork, utc_now
from desflow.server.errors import Invalid

logger = logging.getLogger(__name__)

SCHEDULE_EVERY = 5.0
# With catch-up `none`, how late a due time still starts its run
ON_TIME = timedelta(seconds=60)


async def start_due(server: Server) -> None:
    """Adds the runs of every schedule that is due. A schedule with an error keeps it
    as its `last_error`, and the others go on.

    Args:
        server: The server.
    """
    now = server.clock()
    async with server.database.write() as work:
        for schedule in await repositories.due_schedules(work.connection, now):
            try:
                async with work.savepoint():
                    await _start(server, work, schedule, now)
            except Exception as exc:
                await _keep_error(work, schedule, exc)
        await server.executor.submit(work)
    server.scheduler_pass_at = now


async def _start(
    server: Server, work: UnitOfWork, schedule: Dict[str, Any], now: datetime
) -> None:
    connection, cron = work.connection, schedule["cron"]
    zone = check_zone(schedule["timezone"])
    simulation = await repositories.get_simulation(connection, schedule["simulation"])
    assert simulation is not None  # a key of the schedule's row
    version = await repositories.get_version(
        connection,
        simulation["name"],
        schedule["version"] or simulation["current_version"],
    )
    assert version is not None
    if version["parse_status"] == "pending":
        return  # the next pass finds the schedule due again
    keep = schedule["max_catchup"] if schedule["catchup"] == "all" else 1
    due = last_due(cron, zone, schedule["next_run_at"], now, keep)
    values = {"next_run_at": next_due(cron, zone, now), "last_error": None}
    if due:
        values["last_due_at"] = due[-1]
    await repositories.update_schedule(connection, schedule["schedule_id"], values)
    if schedule["catchup"] == "none":
        due = [moment for moment in due if now - moment < ON_TIME]
    key = schedule["schedule_id"]
    due = [
        moment
        for moment in (one.astimezone(timezone.utc) for one in due)
        if not await repositories.has_run_for(connection, key, moment)
    ]
    if not due:
        return
    run = _run_values(schedule, version)
    if await _make_room(server, work, schedule, run["status"] == "queued"):
        await _add_runs(work, run, due)


async def _make_room(
    server: Server, work: UnitOfWork, schedule: Dict[str, Any], can_start: bool
) -> bool:
    """Whether new runs may be added beside the schedule's active ones, once `replace`
    has ended those. It ends none for a run that cannot start."""
    if schedule["overlap"] == "allow":
        return True
    active = await repositories.active_runs_of(work.connection, schedule["schedule_id"])
    if schedule["overlap"] == "skip":
        return not active
    for run in active if can_start else ():
        await services.end_run(server, work, run)
    return True


def _run_values(schedule: Dict[str, Any], version: Dict[str, Any]) -> Dict[str, Any]:
    """The columns of a schedule's runs, queued, or failed when its values do not fit
    the version."""
    run: Dict[str, Any] = {
        "simulation": schedule["simulation"],
        "version": version["version"],
        "started_by": f"schedule:{schedule['schedule_id']}",
        "actor": schedule["created_by"],
        "schedule_id": schedule["schedule_id"],
        "one_at_a_time": schedule["overlap"] != "allow",
        "changes_not_stored": 0,
    }
    try:
        run.update(services.scheduled_values(schedule, version), status="queued")
    except Invalid as exc:
        # A run that failed is in the list of runs and sends a notice, which an error
        # on the schedule alone does not
        kept = ("params", "until_seconds", "factor", "seed")
        run.update({name: schedule[name] for name in kept})
        run.update(status="failed", error=str(exc), ended_at=utc_now())
    return run


async def _add_runs(work: UnitOfWork, run: Dict[str, Any], due: List[datetime]) -> None:
    for moment in due:
        made = {
            "run_id": str(uuid.uuid4()),
            "scheduled_for": moment,
            "created_at": utc_now(),
        }
        await repositories.add_run(work.connection, {**run, **made})


async def _keep_error(
    work: UnitOfWork, schedule: Dict[str, Any], exc: Exception
) -> None:
    """Keeps a schedule's error, and logs it when it is new."""
    error = str(exc) or type(exc).__name__
    if error == schedule["last_error"]:
        return
    logger.error("Schedule %r cannot start its run: %s", schedule["name"], error)
    await repositories.update_schedule(
        work.connection, schedule["schedule_id"], {"last_error": error}
    )
