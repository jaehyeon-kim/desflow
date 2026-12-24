"""The reads of the routes and pages. They change nothing and hold no rules."""

import asyncio
import csv
import io
import uuid
from datetime import timedelta
from typing import Any, Dict, Iterable, List, Optional, Sequence

import orjson
import sqlalchemy as sa

from desflow.server import repositories, schemas
from desflow.server.child import LOG_FILE
from desflow.server.context import Server
from desflow.server.db import (
    param_changes,
    runs,
    schedules,
    simulations,
    utc_now,
    versions,
)
from desflow.server.domain import ACTIVE, not_responding_since
from desflow.server.errors import Invalid, NotFound
from desflow.server.executors.local import last_lines
from desflow.server.live import Item, LiveRun
from desflow.server.storage import RUNS, VERSIONS

MAX_RUNS_LISTED = 500
# How old the scheduler's last pass may be; one starts every few seconds
_PASS_WITHIN = timedelta(seconds=30)


async def list_simulations(
    server: Server, include_deleted: bool = False
) -> schemas.SimulationList:
    """Every simulation, by name, and the folders that are none.

    Args:
        server: The server.
        include_deleted: Whether deleted simulations are listed too.
    """
    query = (
        sa.select(simulations, versions.c.parse_status)
        .add_columns(versions.c.parse_error, versions.c.sim_id)
        .join(
            versions,
            sa.and_(
                versions.c.simulation == simulations.c.name,
                versions.c.version == simulations.c.current_version,
            ),
        )
        .order_by(simulations.c.name)
    )
    if not include_deleted:
        query = query.where(simulations.c.deleted_at.is_(None))
    async with server.database.read() as connection:
        rows = (await connection.execute(query)).mappings().all()
    return schemas.SimulationList(
        sims=[schemas.SimulationSummary(**row) for row in rows],
        rejected=[
            schemas.RejectedFolder(folder=folder, error=error)
            for folder, error in sorted(server.files.rejected.items())
        ],
    )


async def get_simulation(
    server: Server, name: str, version: Optional[str] = None
) -> schemas.SimulationDetail:
    """A simulation with one of its versions.

    Args:
        server: The server.
        name: The simulation.
        version: The version, or None for the current one.

    Raises:
        NotFound: If there is no such simulation or version.
    """
    async with server.database.read() as connection:
        row = await repositories.get_simulation(connection, name)
        if row is None:
            raise NotFound(f"there is no simulation {name!r}")
        wanted = version or row["current_version"]
        shown = await repositories.get_version(connection, name, wanted)
        if shown is None:
            raise NotFound(f"simulation {name!r} has no version {wanted!r}")
        query = (
            sa.select(versions.c.version, versions.c.detected_at)
            .add_columns(versions.c.parse_status)
            .where(versions.c.simulation == name)
            .order_by(versions.c.detected_at.desc())
        )
        every = (await connection.execute(query)).mappings().all()
    return schemas.SimulationDetail(
        **{**row, **{k: shown[k] for k in ("parse_status", "parse_error", "sim_id")}},
        version=wanted,
        entry_file=shown["entry_file"],
        files=sorted(shown["files"]),
        factor=shown["factor"],
        until=shown["until_seconds"],
        registry_paths=shown["registry_paths"] or [],
        has_graph=shown["explain"] is not None,
        versions=[schemas.VersionSummary(**one) for one in every],
    )


async def _version_row(
    server: Server, name: str, version: Optional[str]
) -> Dict[str, Any]:
    async with server.database.read() as connection:
        row = await repositories.get_simulation(connection, name)
        found = row and await repositories.get_version(
            connection, name, version or row["current_version"]
        )
    if not found:
        raise NotFound(f"there is no simulation {name!r} with that version")
    return found


async def get_graph(
    server: Server, name: str, version: Optional[str] = None
) -> Dict[str, Any]:
    """The graph of a version with its queueing estimates, as `desflow explain
    --json` prints it.

    Args:
        server: The server.
        name: The simulation.
        version: The version, or None for the current one.

    Raises:
        NotFound: If there is no such version, or it has no graph.
    """
    row = await _version_row(server, name, version)
    if row["explain"] is None:
        raise NotFound(f"version {row['version']} of {name!r} has no graph")
    return row["explain"]


async def read_file(
    server: Server, name: str, path: str, version: Optional[str] = None
) -> str:
    """The text of one file of a version.

    Args:
        server: The server.
        name: The simulation.
        path: The file's path below the folder.
        version: The version, or None for the current one.

    Raises:
        NotFound: If there is no such version or file.
        Invalid: If the file is not text.
    """
    row = await _version_row(server, name, version)
    # Only a file the version names is read, so a path cannot leave the folder
    data = None
    if path in row["files"]:
        key = f"{VERSIONS}/{name}/{row['version']}/{path}"
        data = await asyncio.to_thread(server.storage.read, key)
    if data is None:
        raise NotFound(f"version {row['version']} of {name!r} has no file {path!r}")
    try:
        return data.decode()
    except UnicodeDecodeError:
        raise Invalid(f"{path!r} is not a text file") from None


async def list_runs(
    server: Server,
    simulation: Optional[str] = None,
    status: Optional[str] = None,
    schedule_id: Optional[int] = None,
    limit: int = 50,
    before: Optional[str] = None,
) -> List[schemas.RunSummary]:
    """Runs, newest first.

    Args:
        server: The server.
        simulation: Only runs of this simulation.
        status: Only runs with this status, or `active` for every active one.
        schedule_id: Only runs of this schedule.
        limit: How many at most.
        before: The last run of the page before.

    Raises:
        NotFound: If `before` is not a run.
    """
    query = sa.select(runs).order_by(runs.c.created_at.desc(), runs.c.run_id.desc())
    if simulation is not None:
        query = query.where(runs.c.simulation == simulation)
    if status == "active":
        query = query.where(runs.c.status.in_(ACTIVE))
    elif status is not None:
        query = query.where(runs.c.status == status)
    if schedule_id is not None:
        query = query.where(runs.c.schedule_id == schedule_id)
    async with server.database.read() as connection:
        if before is not None:
            last = await repositories.get_run(connection, run_key(before))
            if last is None:
                raise NotFound(f"there is no run {before!r}")
            query = query.where(
                sa.tuple_(runs.c.created_at, runs.c.run_id)
                < sa.tuple_(
                    sa.bindparam("at", last["created_at"], runs.c.created_at.type),
                    sa.bindparam("id", last["run_id"], runs.c.run_id.type),
                )
            )
        query = query.limit(max(1, min(limit, MAX_RUNS_LISTED)))
        rows = (await connection.execute(query)).mappings().all()
    return [schemas.RunSummary(**_summary(server, dict(row))) for row in rows]


def run_key(run_id: str) -> str:
    """A run's id in the form the database holds, or raises `NotFound` when the text
    is not an id.

    Args:
        run_id: The id as a caller gave it.
    """
    try:
        return str(uuid.UUID(run_id))
    except ValueError:
        raise NotFound(f"there is no run {run_id!r}") from None


async def run_row(server: Server, run_id: str) -> Dict[str, Any]:
    """A run's row, or raises `NotFound`.

    Args:
        server: The server.
        run_id: The run.
    """
    async with server.database.read() as connection:
        row = await repositories.get_run(connection, run_key(run_id))
    if row is None:
        raise NotFound(f"there is no run {run_id!r}")
    return row


def _summary(server: Server, row: Dict[str, Any]) -> Dict[str, Any]:
    """The row with what the memory knows better: the clock and the time of the last
    step, which the database gets every few seconds."""
    live = server.executor.live(row["run_id"])
    if live is not None and row["status"] in ACTIVE:
        row["sim_ts"] = live.sim_ts if live.sim_ts is not None else row["sim_ts"]
        row["last_step_at"] = live.last_step_at or row["last_step_at"]
    closing = live is not None and live.batches_left is not None
    stuck = not_responding_since(row, utc_now(), closing)
    return {**row, "until": row["until_seconds"], "not_responding_since": stuck}


async def get_run(server: Server, run_id: str) -> schemas.RunDetail:
    """Everything about a run.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run.
    """
    row = await run_row(server, run_id)
    live = server.executor.live(row["run_id"]) if row["status"] in ACTIVE else None
    state, batches = None, None
    if live is not None:
        batches = live.batches_left
        state = schemas.LiveState(
            values=dict(live.values),
            telemetry=dict(live.telemetry),
            records=live.records,
            dropped=live.dropped,
        )
    return schemas.RunDetail(**_summary(server, row), batches_left=batches, live=state)


async def get_history(
    server: Server, run_id: str, paths: Optional[Sequence[str]] = None
) -> schemas.TelemetryHistory:
    """The telemetry of a run over its whole length, shortened, during the run and
    after it.

    Args:
        server: The server.
        run_id: The run.
        paths: Only these telemetry names, or None for all.

    Raises:
        NotFound: If there is no such run.
    """
    row = await run_row(server, run_id)
    live = server.executor.live(row["run_id"])
    if live is not None:
        document = live.history()
    else:
        key = f"{RUNS}/{row['run_id']}/telemetry.json"
        data = await asyncio.to_thread(server.storage.read, key)
        document = orjson.loads(data) if data else {}
    if paths:
        series = document.get("series", {})
        document = {**document, "series": {p: series[p] for p in paths if p in series}}
    return schemas.TelemetryHistory(**document)


async def live_run(server: Server, run_id: str) -> LiveRun:
    """What the server still holds in memory about a run.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run, or its records have been freed.
    """
    row = await run_row(server, run_id)
    live = server.executor.live(row["run_id"])
    if live is None:
        raise NotFound(
            "the server holds no records of this run: it keeps those of active runs and "
            "of the last runs that ended"
            if row["status"] != "queued"
            else "the run has not started yet"
        )
    return live


async def get_records(
    server: Server,
    run_id: str,
    kinds: Optional[Sequence[str]] = None,
    limit: int = 5000,
) -> List[schemas.LiveRecord]:
    """The newest records of a run that the server still holds, oldest first.

    Args:
        server: The server.
        run_id: The run.
        kinds: Only records of these types, or None for all.
        limit: How many at most.

    Raises:
        NotFound: If there is no such run, or its records have been freed.
    """
    live = await live_run(server, run_id)
    items = live.since(0, list(kinds) if kinds else None)
    return [live_record(item) for item in items[max(0, len(items) - limit) :]]


def live_record(item: Item) -> schemas.LiveRecord:
    """An item of a run's stream as the API gives it.

    Args:
        item: The item.
    """
    return schemas.LiveRecord(seq=item[0], type=item[1], data=item[2])


def history_csv(history: schemas.TelemetryHistory) -> str:
    """A telemetry history as CSV, one row for each reading.

    Args:
        history: The history.
    """
    rows = (
        (path, *point)
        for path, series in history.series.items()
        for point in series.points
    )
    return _csv(("path_id", "sim_ts", "value"), rows)


def records_csv(records: Sequence[schemas.LiveRecord]) -> str:
    """Records as CSV. `name` is what the record is about: an event's key, or the path
    of a reading or a label. A value that is not a single one is JSON.

    Args:
        records: The records.
    """
    rows = []
    for record in records:
        data = record.data
        name = data.get("key", data.get("path_id", data.get("path")))
        value = data.get("value", data.get("label"))
        if isinstance(value, (dict, list)):
            value = orjson.dumps(value).decode()
        times = data.get("sim_ts"), data.get("timestamp")
        rows.append((record.seq, record.type, *times, name, value))
    return _csv(("seq", "type", "sim_ts", "timestamp", "name", "value"), rows)


def _csv(header: Sequence[str], rows: Iterable[Sequence[Any]]) -> str:
    text = io.StringIO()
    writer = csv.writer(text, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return text.getvalue()


async def get_changes(server: Server, run_id: str) -> List[schemas.ParamChange]:
    """The parameter changes a run applied, oldest first.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run.
    """
    row = await run_row(server, run_id)
    query = (
        sa.select(param_changes)
        .where(param_changes.c.run_id == row["run_id"])
        .order_by(param_changes.c.change_id)
    )
    async with server.database.read() as connection:
        rows = (await connection.execute(query)).mappings().all()
    return [schemas.ParamChange(**change) for change in rows]


async def get_log(server: Server, run_id: str, tail: int = 200) -> str:
    """The end of a run's log, during the run and after it.

    Args:
        server: The server.
        run_id: The run.
        tail: How many lines at most.

    Raises:
        NotFound: If there is no such run.
    """
    row = await run_row(server, run_id)
    local = server.settings.runs_dir / row["run_id"] / LOG_FILE
    if local.is_file():
        return "\n".join(await asyncio.to_thread(last_lines, local, tail))
    key = f"{RUNS}/{row['run_id']}/{LOG_FILE}"
    return "\n".join(await asyncio.to_thread(server.storage.last_lines, key, tail))


async def list_schedules(server: Server) -> List[schemas.ScheduleDetail]:
    """Every schedule, by name.

    Args:
        server: The server.
    """
    return await _schedules(server, _schedule_query().order_by(schedules.c.name))


async def get_schedule(server: Server, schedule_id: int) -> schemas.ScheduleDetail:
    """One schedule.

    Args:
        server: The server.
        schedule_id: The schedule.

    Raises:
        NotFound: If there is no such schedule.
    """
    query = _schedule_query().where(schedules.c.schedule_id == schedule_id)
    found = await _schedules(server, query)
    if not found:
        raise NotFound(f"there is no schedule {schedule_id}")
    return found[0]


def _schedule_query() -> Any:
    """The schedules, each with its newest run."""
    other = runs.alias()
    newest = (
        sa.select(other.c.run_id)
        .where(other.c.schedule_id == schedules.c.schedule_id)
        .order_by(other.c.scheduled_for.desc())
        .limit(1)
        .scalar_subquery()
    )
    return sa.select(
        schedules, runs.c.run_id, runs.c.status, runs.c.started_at
    ).select_from(schedules.outerjoin(runs, runs.c.run_id == newest))


async def _schedules(server: Server, query: Any) -> List[schemas.ScheduleDetail]:
    async with server.database.read() as connection:
        rows = (await connection.execute(query)).mappings().all()
    return [
        schemas.ScheduleDetail(
            **row,
            until=row["until_seconds"],
            last_run=None if row["run_id"] is None else schemas.LastRun(**row),
        )
        for row in rows
    ]


async def get_health(server: Server) -> schemas.Health:
    """Whether the server works.

    Args:
        server: The server.
    """
    database: schemas.State = "ok"
    storage: schemas.State = "ok"
    try:
        async with server.database.read() as connection:
            await connection.execute(sa.select(1))
    except Exception:  # any error means it cannot be used
        database = "error"
    try:
        await asyncio.wait_for(asyncio.to_thread(server.storage.check), 5.0)
    except Exception:
        storage = "error"
    last = server.scheduler_pass_at
    late = server.clock() - (last or server.started_at) > _PASS_WITHIN
    return schemas.Health(
        db=database,
        storage=storage,
        scheduler=schemas.SchedulerHealth(
            status="not running" if late else "ok", last_pass_at=last
        ),
        active_runs=server.executor.active(),
    )
