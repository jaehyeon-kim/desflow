"""Every change the API and the pages can make. Each checks its request, writes in one
unit of work and hands the rest to the executor or the file sync."""

import asyncio
import logging
import uuid
from datetime import datetime, timezone
from importlib import resources
from typing import Any, Dict, Mapping, Optional, Union

from pydantic import ValidationError

from desflow.blueprint.models import read_instant
from desflow.server import domain, drafts, repositories, schemas, views
from desflow.server.context import Server
from desflow.server.cron import check_cron, check_zone, next_due
from desflow.server.db import utc_now
from desflow.server.errors import Conflict, Invalid, NotFound, problems
from desflow.server.hiding import is_hidden
from desflow.server.kept_secrets import check_secret
from desflow.server.storage import VERSIONS
from desflow.server.views import run_key

logger = logging.getLogger(__name__)

# How long a change waits for the run to answer
CHANGE_WAIT = 5.0
EXAMPLE = "packers"


async def upload_simulation(
    server: Server, name: str, files: Mapping[str, bytes]
) -> schemas.Uploaded:
    """Replaces a simulation's folder with the files, or makes it.

    Args:
        server: The server.
        name: The simulation.
        files: The files' contents, by their path below the folder.

    Raises:
        Invalid: If the name or a file's path is not allowed, or there is not exactly
            one entry file.
    """
    domain.check_name(name)
    domain.check_files(files)
    files = domain.with_entry_name(files)
    domain.entry_file(files)
    async with server.database.read() as connection:
        before = await repositories.version_numbers(connection, [name])
    version = await server.files.upload(name, files)
    async with server.database.read() as connection:
        numbers = await repositories.version_numbers(connection, [name])
    return schemas.Uploaded(
        name=name,
        version=version,
        version_number=numbers[name, version],
        known=(name, version) in before,
    )


async def add_example(server: Server) -> schemas.Uploaded:
    """Adds the example simulation, orders that wait for packers.

    Args:
        server: The server.

    Raises:
        Conflict: If there is a simulation with its name, also a deleted one.
    """
    async with server.database.read() as connection:
        if await repositories.get_simulation(connection, EXAMPLE) is not None:
            raise Conflict(f"there is already a simulation {EXAMPLE!r}")
    data = resources.files("desflow.server").joinpath("examples/packers.yaml")
    files = {domain.ENTRY_FILES[0]: data.read_bytes()}
    return await upload_simulation(server, EXAMPLE, files)


async def add_draft(server: Server, name: str, blueprint: str, actor: str) -> str:
    """Adds a simulation from a blueprint that an agent wrote.

    Args:
        server: The server.
        name: The new simulation.
        blueprint: The text of the blueprint.
        actor: Who asked, for the server's log.

    Returns:
        str: Its version, which can run.

    Raises:
        Invalid: If the name is not allowed, the blueprint holds more than an agent may
            write, or it cannot be read.
        Conflict: If there is or was a simulation with the name.
    """
    await asyncio.to_thread(drafts.check_draft, blueprint)
    files = {domain.ENTRY_FILES[0]: blueprint.encode()}
    return await _add_new(server, name, files, {}, actor)


async def add_variant(
    server: Server,
    simulation: schemas.SimulationDetail,
    name: str,
    params: Mapping[str, Any],
    actor: str,
) -> str:
    """Adds a copy of a simulation with other numbers in its blueprint.

    Args:
        server: The server.
        simulation: The version to copy.
        name: The new simulation.
        params: The new values by path.
        actor: Who asked, for the server's log.

    Returns:
        str: The version of the copy, which can run.

    Raises:
        Invalid: If the name is not allowed, the simulation is written in Python, or its
            blueprint does not write a value as a plain number.
        Conflict: If there is or was a simulation with the name.
    """
    async with server.database.read() as connection:
        row = await usable_version(connection, simulation.name, simulation.version)
    if row["entry_file"] != domain.ENTRY_FILES[0]:
        raise Invalid(
            f"{simulation.name!r} is written in Python, and a variant changes the "
            f"numbers of a YAML file"
        )
    if not params:
        raise Invalid("a variant needs at least one override")
    values = domain.check_params(row["registry_paths"], params)
    domain.check_capacities(row["registry_paths"], values)
    key = f"{VERSIONS}/{row['simulation']}/{row['version']}"
    files = await asyncio.to_thread(server.storage.read_folder, key)
    if row["entry_file"] not in files:
        raise Conflict(f"the storage no longer holds {simulation.name!r}")
    text = files[row["entry_file"]].decode("utf-8")
    text = await asyncio.to_thread(drafts.with_values, text, row["sim_id"], values)
    files[row["entry_file"]] = text.encode()
    return await _add_new(server, name, files, values, actor)


async def _add_new(
    server: Server,
    name: str,
    files: Mapping[str, bytes],
    params: Mapping[str, Any],
    actor: str,
) -> str:
    """Adds a simulation under a new name, once it reads and has the values of `params`."""
    domain.check_name(name)

    def check(found: Mapping[str, Any]) -> None:
        held = {one["path"]: one["value"] for one in found["registry_paths"]}
        wrong = [path for path, value in params.items() if held.get(path) != value]
        if wrong:
            raise Invalid(
                f"the model gives another value to {', '.join(wrong)} than its file says"
            )

    version = await server.files.create(name, files, check)
    logger.info("%s added the simulation %s, version %s", actor, name, version)
    return version


async def delete_simulation(server: Server, name: str) -> None:
    """Deletes a simulation's folder and disables its schedules. Its versions and runs
    stay.

    Args:
        server: The server.
        name: The simulation.

    Raises:
        NotFound: If there is no such simulation.
    """
    async with server.database.read() as connection:
        row = await repositories.get_simulation(connection, name)
    if row is None or row["deleted_at"] is not None:
        raise NotFound(f"there is no simulation {name!r}")
    await server.files.delete(name)


async def usable_version(
    connection: Any, name: str, version: Optional[str]
) -> Dict[str, Any]:
    """The version that a run, a schedule or an evaluation asks for, once it can be
    used.

    Args:
        connection: A connection to the database.
        name: The simulation.
        version: The version, or None for the current one.

    Raises:
        NotFound: If there is no such simulation or version.
        Conflict: If the simulation is deleted or the version is still being read.
        Invalid: If the version cannot run.
    """
    simulation = await repositories.get_simulation(connection, name)
    if simulation is None:
        raise NotFound(f"there is no simulation {name!r}")
    if simulation["deleted_at"] is not None:
        raise Conflict(f"simulation {name!r} is deleted")
    wanted = version or simulation["current_version"]
    row = await repositories.get_version(connection, name, wanted)
    if row is None:
        raise NotFound(f"simulation {name!r} has no version {wanted!r}")
    if row["parse_status"] == "pending":
        raise Conflict(f"version {wanted} of {name!r} is still being read; try again")
    _check_readable(row)
    return row


def _check_readable(row: Mapping[str, Any]) -> None:
    if row["parse_status"] == "error":
        raise Invalid(
            f"version {row['version']} of {row['simulation']!r} cannot run: "
            f"{row['parse_error']}"
        )


def _start_values(
    row: Mapping[str, Any],
    request: Union[schemas.RunRequest, schemas.ScheduleRequest],
) -> Dict[str, Any]:
    """The columns that say how a run starts, checked against its version."""
    params = domain.check_params(row["registry_paths"], request.params)
    domain.check_capacities(row["registry_paths"], params)
    for name in ("logical_start_time", "go_live_at"):
        check_instant(getattr(request, name), name)
    return {
        "params": params,
        "until_seconds": (
            row["until_seconds"] if request.until is None else request.until
        ),
        "factor": row["factor"] if request.factor is None else request.factor,
        "seed": request.seed,
        "logical_start_time": request.logical_start_time,
        "go_live_at": request.go_live_at,
    }


def check_instant(value: Optional[str], name: str) -> None:
    """Refuses a start time that a run could not read.

    Args:
        value: The time as given, or None.
        name: The field's name.

    Raises:
        Invalid: If it is not `now`, a signed duration or an ISO time.
    """
    if value is None:
        return
    try:
        read_instant(value, name, None, datetime.now(timezone.utc))
    except (ValueError, OverflowError) as exc:
        raise Invalid(f"{name}: {exc}") from None


async def start_run(
    server: Server, request: schemas.RunRequest, started_by: str
) -> "tuple[schemas.RunStarted, bool]":
    """Adds a run, which starts as soon as there is room for it.

    Args:
        server: The server.
        request: What to run.
        started_by: `ui`, `api` or `mcp`.

    Returns:
        tuple[RunStarted, bool]: The run, and whether it is new: a `request_key` that
            is known already gives the run it started.

    Raises:
        NotFound: If there is no such simulation or version.
        Conflict: If the simulation is deleted or its version is still being read.
        Invalid: If the version cannot run or a value does not fit.
    """
    async with server.database.write() as work:
        if request.request_key is not None:
            known = await repositories.run_with_key(
                work.connection, request.request_key
            )
            if known is not None:
                return schemas.RunStarted(**known), False
        version = await usable_version(
            work.connection, request.simulation, request.version
        )
        run = {
            "run_id": str(uuid.uuid4()),
            "simulation": request.simulation,
            "version": version["version"],
            "status": "queued",
            **_start_values(version, request),
            "started_by": started_by,
            "actor": request.actor,
            "reason": request.reason,
            "request_key": request.request_key,
            "one_at_a_time": False,
            "created_at": utc_now(),
            "changes_not_stored": 0,
        }
        number = await repositories.add_run(work.connection, run)
        await server.executor.submit(work)
    return schemas.RunStarted(**run, number=number), True


async def stop_run(server: Server, run_id: str) -> schemas.RunStatus:
    """Stops a run, or cancels one that is still queued.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run.
        Conflict: If it has ended.
    """
    run_id = run_key(run_id)
    async with server.database.write() as work:
        run = await repositories.get_run(work.connection, run_id, lock=True)
        if run is None:
            raise NotFound(f"there is no run {run_id!r}")
        status = run["status"]
        if status in domain.ENDED:
            raise Conflict(f"the run has already ended as {status}")
        status = await end_run(server, work, run)
    return schemas.RunStatus(run_id=run_id, status=status)


async def end_run(server: Server, work: Any, run: Mapping[str, Any]) -> str:
    """Stops an active run, or cancels it while it is queued, and gives its new status.

    Args:
        server: The server.
        work: The unit of work, which holds the lock on the run's row.
        run: The run's row.
    """
    run_id = run["run_id"]
    if run["status"] == "queued":
        await cancel_queued(server, work, run_id)
        return "cancelled"
    if run["status"] != "stopping":
        values = {"status": "stopping", "stop_requested_at": utc_now()}
        await repositories.update_run(work.connection, run_id, values)
        await server.executor.stop(work, run_id)
    return "stopping"


async def cancel_queued(server: Server, work: Any, run_id: str) -> None:
    """Ends a queued run, which has no process to stop.

    Args:
        server: The server.
        work: The unit of work, which holds the lock on the run's row.
        run_id: The run.

    Raises:
        Conflict: If the run is no longer queued.
    """
    now = utc_now()
    values = {"status": "cancelled", "ended_at": now, "stop_requested_at": now}
    if not await repositories.update_run(
        work.connection, run_id, values, status="queued"
    ):
        raise Conflict("the run has just started, so it cannot be cancelled; stop it")
    await server.executor.submit(work)


async def change_params(
    server: Server, run_id: str, request: schemas.ParamsRequest
) -> schemas.ParamsResult:
    """Changes parameters of a run while it runs, and waits a few seconds for what
    the run stored.

    Args:
        server: The server.
        run_id: The run.
        request: The values by path.

    Raises:
        NotFound: If there is no such run.
        Conflict: If it is not starting or running, or ends before it answers.
        Invalid: If a path is unknown, a value has the wrong type, or the run refuses
            every value.
    """
    run_id = run_key(run_id)
    async with server.database.read() as connection:
        run = await repositories.get_run(connection, run_id)
        if run is None:
            raise NotFound(f"there is no run {run_id!r}")
        if run["status"] not in ("starting", "running"):
            raise Conflict(f"the run is {run['status']}, so it takes no changes")
        if run["started_by"] == domain.EVALUATION:
            raise Conflict("only the agent that is evaluated changes this run")
        version = await repositories.get_version(
            connection, run["simulation"], run["version"]
        )
    assert version is not None  # a key of the run's row
    params = domain.check_params(version["registry_paths"], request.params)
    values = [(path, params[path]) for path in domain.live_order(params)]
    answer = await server.executor.change(
        run_id, values, request.actor, request.reason, CHANGE_WAIT
    )
    if answer.pop("ended"):
        applied = ", ".join(answer["applied"]) or "nothing"
        raise Conflict(f"the run ended before it answered; applied: {applied}")
    result = schemas.ParamsResult(**answer)
    if len(result.rejected) == len(values):
        raise Invalid(
            "; ".join(f"{path}: {why}" for path, why in result.rejected.items())
        )
    return result


def scheduled_values(
    schedule: Mapping[str, Any], version: Mapping[str, Any]
) -> Dict[str, Any]:
    """The columns that say how a schedule's run starts.

    Args:
        schedule: The schedule's row.
        version: The row of the version it runs.

    Raises:
        Invalid: If the version cannot run, or the schedule's values do not fit it.
    """
    _check_readable(version)
    names = ("simulation", "params", "factor", "seed")
    request = schemas.RunRequest(
        **{name: schedule[name] for name in names},
        until=schedule["until_seconds"],
        logical_start_time=schedule["logical_start_time"],
        go_live_at=schedule["go_live_at"],
    )
    return _start_values(version, request)


async def create_schedule(
    server: Server, request: schemas.ScheduleRequest
) -> schemas.ScheduleDetail:
    """Adds a schedule.

    Args:
        server: The server.
        request: The schedule.

    Raises:
        NotFound: If there is no such simulation or version.
        Conflict: If the name is taken, the simulation is deleted or its version is
            still being read.
        Invalid: If the cron expression, the time zone or a value does not fit.
    """
    async with server.database.write() as work:
        values = await _schedule_values(server, work.connection, request, None)
        now = utc_now()
        values.update(created_by=request.actor, created_at=now, updated_at=now)
        schedule_id = await repositories.add_schedule(work.connection, values)
    return await views.get_schedule(server, schedule_id)


async def change_schedule(
    server: Server, schedule_id: int, change: schemas.ScheduleChange
) -> schemas.ScheduleDetail:
    """Changes some fields of a schedule. Its next due time is found from now when it
    is enabled, or when its cron expression or time zone changes.

    Args:
        server: The server.
        schedule_id: The schedule.
        change: The fields to change.

    Raises:
        NotFound: If there is no such schedule, simulation or version.
        Conflict: As for `create_schedule`.
        Invalid: As for `create_schedule`.
    """
    async with server.database.write() as work:
        held = await repositories.get_schedule(work.connection, schedule_id)
        if held is None:
            raise NotFound(f"there is no schedule {schedule_id}")
        fields = set(schemas.ScheduleRequest.model_fields) - {"actor", "until"}
        merged = {name: held[name] for name in fields}
        merged["until"] = held["until_seconds"]
        merged.update(change.model_dump(exclude_unset=True))
        try:
            request = schemas.ScheduleRequest(**merged)
        except ValidationError as exc:
            raise Invalid(problems(exc)) from None
        values = await _schedule_values(server, work.connection, request, held)
        values.update(updated_at=utc_now(), last_error=None)
        await repositories.update_schedule(work.connection, schedule_id, values)
    return await views.get_schedule(server, schedule_id)


async def _schedule_values(
    server: Server,
    connection: Any,
    request: schemas.ScheduleRequest,
    held: Optional[Mapping[str, Any]],
) -> Dict[str, Any]:
    """The columns of a schedule, checked."""
    named = await repositories.schedule_named(connection, request.name)
    if named is not None and (
        held is None or named["schedule_id"] != held["schedule_id"]
    ):
        raise Conflict(f"there is already a schedule {request.name!r}")
    names = [
        *("name", "simulation", "version", "params", "factor", "seed"),
        *("logical_start_time", "go_live_at", "overlap", "catchup", "max_catchup"),
    ]
    values = {name: getattr(request, name) for name in names}
    values.update(until_seconds=request.until, timezone=request.timezone)
    values.update(enabled=request.enabled, cron=check_cron(request.cron))
    zone = check_zone(request.timezone)
    # A schedule that is off, or is switched off, may be of a simulation that is deleted
    # or no longer reads
    runs_it = ("simulation", "version", "params")
    if request.enabled or held is None or any(values[n] != held[n] for n in runs_it):
        version = await usable_version(connection, request.simulation, request.version)
        values["params"] = _start_values(version, request)["params"]
    for name in ("logical_start_time", "go_live_at"):
        check_instant(values[name], name)
    when = ("enabled", "cron", "timezone")
    if not request.enabled:
        values["next_run_at"] = None
    elif held is None or any(values[name] != held[name] for name in when):
        values["next_run_at"] = next_due(values["cron"], zone, server.clock())
    # Else it stays, so a change does not lose a run that is due
    return values


async def delete_schedule(server: Server, schedule_id: int) -> None:
    """Deletes a schedule and cancels its queued runs. Its active ones go on.

    Args:
        server: The server.
        schedule_id: The schedule.

    Raises:
        NotFound: If there is no such schedule.
    """
    async with server.database.write() as work:
        held = await repositories.get_schedule(work.connection, schedule_id, lock=True)
        if held is None:
            raise NotFound(f"there is no schedule {schedule_id}")
        for run in await repositories.active_runs_of(work.connection, schedule_id):
            if run["status"] == "queued":
                await cancel_queued(server, work, run["run_id"])
        await repositories.delete_schedule(work.connection, schedule_id)


async def save_secret(
    server: Server, name: str, change: schemas.SecretChange
) -> schemas.SecretSaved:
    """Adds or replaces a secret, and reads the simulations again that could not be read
    without it.

    Args:
        server: The server.
        name: The environment variable that a run reads it from.
        change: Its value and its simulations.

    Raises:
        Invalid: If a name or the value is not allowed.
        Conflict: If secrets are not changed here.
        NotFound: If the value is to stay and there is no such secret.
    """
    value = None if change.value is None else change.value.get_secret_value()
    check_secret(name, value)
    for simulation in change.simulations:
        domain.check_name(simulation)
    saved = await server.secrets.put(name, value, change.simulations, change.actor)
    await server.files.inspect_failed(change.simulations)
    return schemas.SecretSaved(
        name=name,
        simulations=sorted(set(change.simulations)),
        hidden=not saved or is_hidden(saved),
    )


async def delete_secret(server: Server, name: str) -> None:
    """Deletes a secret.

    Args:
        server: The server.
        name: The secret.

    Raises:
        Conflict: If secrets are not deleted here.
        NotFound: If there is no such secret.
    """
    await server.secrets.delete(name)
