"""The reads of the routes and pages. They change nothing and hold no rules."""

import asyncio
import csv
import io
import uuid
from datetime import datetime, timedelta
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
)

import orjson
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from desflow.explain.models import VERIFY_HINT
from desflow.server import (
    evaluation_tables,
    readings,
    repositories,
    run_graph,
    schemas,
)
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
from desflow.server.domain import (
    ACTIVE,
    WITH_PROCESS,
    not_responding_since,
    values_after,
)
from desflow.server.errors import Invalid, NotFound
from desflow.server.live import Item, LiveRun
from desflow.server.runner import LOG_LINES, last_lines
from desflow.server.storage import RUNS, VERSIONS

MAX_RUNS_LISTED = 500
_RECENT_RUNS = 10
# Of how many runs the changes stay in memory
_KEPT_CHANGES = 5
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
        rows = [dict(r) for r in (await connection.execute(query)).mappings()]
        more = await _about_simulations(connection, [row["name"] for row in rows])
    return schemas.SimulationList(
        sims=[
            schemas.SimulationSummary(
                **row, **more(row["name"], row["current_version"])
            )
            for row in rows
        ],
        rejected=[
            schemas.RejectedFolder(folder=folder, error=error)
            for folder, error in sorted(server.files.rejected.items())
        ],
    )


async def _about_simulations(
    connection: AsyncConnection, names: Sequence[str]
) -> Callable[[str, str], Dict[str, Any]]:
    """What the summary of a simulation holds from other tables, by its name and its
    current version."""
    numbers = await repositories.version_numbers(connection, names)
    recent = await repositories.recent_runs(connection, names, _RECENT_RUNS)
    query = (
        sa.select(schedules.c.simulation, sa.func.min(schedules.c.next_run_at))
        .where(schedules.c.enabled, schedules.c.simulation.in_(names))
        .group_by(schedules.c.simulation)
    )
    due = {row[0]: row[1] for row in await connection.execute(query)}

    def of(name: str, version: str) -> Dict[str, Any]:
        return {
            "version_number": numbers[name, version],
            "recent_runs": [schemas.RecentRun(**r) for r in recent.get(name, [])],
            "next_run_at": due.get(name),
        }

    return of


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
        numbers = await repositories.version_numbers(connection, [name])
        more = await _about_simulations(connection, [name])
    return schemas.SimulationDetail(
        **{**row, **{k: shown[k] for k in ("parse_status", "parse_error", "sim_id")}},
        **more(name, row["current_version"]),
        version=wanted,
        entry_file=shown["entry_file"],
        files=sorted(shown["files"]),
        factor=shown["factor"],
        until=shown["until_seconds"],
        registry_paths=_parameters(shown),
        has_graph=shown["explain"] is not None,
        pattern=shown["pattern"],
        versions=[
            schemas.VersionSummary(
                **one,
                number=numbers[name, one["version"]],
                is_current=one["version"] == row["current_version"],
            )
            for one in every
        ],
    )


def _parameters(version: Mapping[str, Any]) -> List[schemas.RegistryPath]:
    """The parameters of a version with their names in words."""
    sim_id, explained = version["sim_id"], version["explain"]
    return [
        schemas.RegistryPath(
            **one, **readings.parameter(one["path"], sim_id, explained)._asdict()
        )
        for one in version["registry_paths"] or []
    ]


async def version_row(
    server: Server, name: str, version: Optional[str]
) -> Dict[str, Any]:
    """The row of a version, or raises `NotFound`.

    Args:
        server: The server.
        name: The simulation.
        version: The version, or None for the current one.
    """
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
    --json` prints it, and a `summary` of them in a sentence.

    Args:
        server: The server.
        name: The simulation.
        version: The version, or None for the current one.

    Raises:
        NotFound: If there is no such version, or it has no graph.
    """
    row = await version_row(server, name, version)
    if row["explain"] is None:
        raise NotFound(f"version {row['version']} of {name!r} has no graph")
    document = _without_hint(row["explain"])
    return {**document, "summary": _summary_of(document)}


def _without_hint(value: Any) -> Any:
    """An explanation without the advice to run `explain --verify`, a command that
    somebody at the server's pages does not have."""
    if isinstance(value, str):
        return value.removesuffix(VERIFY_HINT)
    if isinstance(value, list):
        return [_without_hint(one) for one in value]
    if isinstance(value, dict):
        return {key: _without_hint(one) for key, one in value.items()}
    return value


def _summary_of(document: Mapping[str, Any]) -> str:
    """What the queueing estimates say about the model."""
    for one in document["resources"]:
        if one["name"] == document["bottleneck"]:
            load = f"{one['name']} is the busiest resource"
            if one["status"] == "UNSTABLE":
                return (
                    f"{load}. The work that comes to it is {one['utilization']:.0%} "
                    "of what its units can do, so its queue keeps growing."
                )
            return (
                f"{load}: {one['utilization']:.0%} of its units are in use on average."
            )
    if not document["resources"]:
        return "The model has no resource, so nothing waits for a unit."
    reason = document["bottleneck_reason"]
    return "The busiest resource cannot be estimated" + (
        f": {reason}." if reason else "."
    )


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
    row = await version_row(server, name, version)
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
    ended_after: Optional[datetime] = None,
) -> List[schemas.RunSummary]:
    """Runs, newest first.

    Args:
        server: The server.
        simulation: Only runs of this simulation.
        status: Only runs with this status, or with one of several with commas
            between them; `active` stands for every active one.
        schedule_id: Only runs of this schedule.
        limit: How many at most.
        before: The last run of the page before.
        ended_after: Only runs that ended after it.

    Raises:
        NotFound: If `before` is not a run.
        Invalid: If `ended_after` has no time zone.
    """
    query = sa.select(runs).order_by(runs.c.created_at.desc(), runs.c.run_id.desc())
    if simulation is not None:
        query = query.where(runs.c.simulation == simulation)
    if status is not None:
        wanted = {one.strip() for one in status.split(",")}
        if "active" in wanted:
            wanted |= set(ACTIVE)
        query = query.where(runs.c.status.in_(sorted(wanted)))
    if ended_after is not None:
        if ended_after.tzinfo is None:
            raise Invalid("ended_after needs a time zone, such as Z for UTC")
        query = query.where(runs.c.ended_at > ended_after)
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
        rows = [dict(r) for r in (await connection.execute(query)).mappings()]
        names = await _run_names(connection, rows)
    return [schemas.RunSummary(**await _summary(server, r, names)) for r in rows]


class _RunNames(NamedTuple):
    """The numbers of the versions and the names of the schedules that runs have."""

    versions: Dict[Tuple[str, str], int]
    schedules: Dict[int, str]


async def _run_names(
    connection: AsyncConnection, rows: Sequence[Mapping[str, Any]]
) -> _RunNames:
    numbers = await repositories.version_numbers(
        connection, [row["simulation"] for row in rows]
    )
    wanted = {row["schedule_id"] for row in rows if row["schedule_id"] is not None}
    query = sa.select(schedules.c.schedule_id, schedules.c.name).where(
        schedules.c.schedule_id.in_(sorted(wanted))
    )
    named = {row[0]: row[1] for row in await connection.execute(query)}
    return _RunNames(numbers, named)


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


async def _summary(
    server: Server, row: Dict[str, Any], names: _RunNames
) -> Dict[str, Any]:
    """The row with the names of what it refers to, and with what the memory knows
    better: the clock and the time of the last step, which the database gets every few
    seconds."""
    # An ended run has all in its row, and a page can show many of them
    active = row["status"] in ACTIVE
    live = await server.executor.live(row["run_id"]) if active else None
    if live is not None:
        row["sim_ts"] = live.sim_ts if live.sim_ts is not None else row["sim_ts"]
        row["last_step_at"] = live.last_step_at or row["last_step_at"]
        row["busiest"] = run_graph.busiest(dict(live.telemetry))
    closing = live is not None and live.batches_left is not None
    stuck = not_responding_since(row, utc_now(), closing)
    lines = [line for line in (row["error"] or "").splitlines() if line.strip()]
    return {
        "busiest": None,
        **row,
        "until": row["until_seconds"],
        "not_responding_since": stuck,
        "version_number": names.versions[row["simulation"], row["version"]],
        "schedule_name": names.schedules.get(row["schedule_id"]),
        "error_line": lines[-1].strip() if lines else None,
    }


async def get_run(server: Server, run_id: str) -> schemas.RunDetail:
    """Everything about a run.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run.
    """
    row = await run_row(server, run_id)
    live = (
        await server.executor.live(row["run_id"]) if row["status"] in ACTIVE else None
    )
    state, batches = None, None
    if live is not None:
        batches = live.batches_left
        state = schemas.LiveState(
            values=dict(live.values),
            telemetry=dict(live.telemetry),
            records=live.records,
            dropped=live.dropped,
        )
    async with server.database.read() as connection:
        names = await _run_names(connection, [row])
    summary = await _summary(server, row, names)
    return schemas.RunDetail(**summary, batches_left=batches, live=state)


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
    document = await _history_document(server, row["run_id"])
    if paths:
        series = document.get("series", {})
        document = {**document, "series": {p: series[p] for p in paths if p in series}}
    version = None
    if document.get("series"):
        version = await version_row(server, row["simulation"], row["version"])
    # A long history takes a while, in which the server has to answer others
    return await asyncio.to_thread(_named_history, document, version)


def _named_history(
    document: Mapping[str, Any], version: Optional[Mapping[str, Any]]
) -> schemas.TelemetryHistory:
    """A telemetry history with the name of each series in words."""
    history = schemas.TelemetryHistory(**document)
    if version is None:
        return history
    for path, one in history.series.items():
        named = readings.reading(path, version["sim_id"], version["explain"])
        if named is not None:
            one.label, one.unit = named.label, named.unit
            one.description = named.description
            one.node = named.nodes[0] if named.nodes else None
    return history


async def get_movements(server: Server, run_id: str) -> schemas.Movements:
    """The way of every entity through a run that has ended, up to a limit. It is empty
    before the end, and for a run whose process was killed.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run.
    """
    row = await run_row(server, run_id)
    data = await asyncio.to_thread(server.storage.read, _movements_key(row["run_id"]))
    return schemas.Movements(**(orjson.loads(data) if data else {}))


async def has_movements(server: Server, run_id: str) -> bool:
    """Whether the movements of a run are stored.

    Args:
        server: The server.
        run_id: The run.
    """
    return await asyncio.to_thread(server.storage.has, _movements_key(run_id))


def _movements_key(run_id: str) -> str:
    return f"{RUNS}/{run_id}/movements.json"


async def _history_document(server: Server, run_id: str) -> Dict[str, Any]:
    live = await server.executor.live(run_id)
    if live is not None:
        return live.history()
    key = f"{RUNS}/{run_id}/telemetry.json"
    data = await asyncio.to_thread(server.storage.read, key)
    return orjson.loads(data) if data else {}


async def get_run_graph(server: Server, run_id: str) -> schemas.RunGraph:
    """The graph of a run's model, each part with its present parameters, its readings
    and its state.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run, or its version has no graph.
    """
    row = await run_row(server, run_id)
    version = await version_row(server, row["simulation"], row["version"])
    if version["explain"] is None:
        raise NotFound("the version of this run has no graph")
    history = await _history_document(server, row["run_id"])
    changes = await get_changes(server, run_id)
    live = await server.executor.live(row["run_id"])
    parameters = _present(version, row, changes, live)
    at = live.sim_ts if live is not None else None
    run = run_graph.Run(
        version=version,
        parameters=parameters,
        history=history.get("series", {}),
        telemetry=dict(live.telemetry) if live is not None else {},
        sim_ts=row["sim_ts"] if at is None else at,
        active=row["status"] in ACTIVE,
        as_estimated=not (row["params"] or changes or row["changes_not_stored"]),
    )
    return await asyncio.to_thread(run_graph.build, run)


def _present(
    version: Mapping[str, Any],
    row: Mapping[str, Any],
    changes: Sequence[schemas.ParamChange],
    live: Optional[LiveRun],
) -> List[schemas.RegistryPath]:
    """The parameters of a run's version with the values the run has now."""
    listed = _parameters(version)
    first = {**{one.path: one.value for one in listed}, **row["params"]}
    if live is not None and live.values:
        # The run reports the value of every parameter
        values = {**first, **live.values}
    else:
        values = values_after(first, changes)
    return [
        one.model_copy(update={"value": values.get(one.path, one.value)})
        for one in listed
    ]


async def get_parameters(server: Server, run_id: str) -> List[schemas.RegistryPath]:
    """The parameters of a run with the values it has now, or had at its end.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run.
    """
    row = await run_row(server, run_id)
    version = await version_row(server, row["simulation"], row["version"])
    changes = await get_changes(server, run_id)
    return _present(version, row, changes, await server.executor.live(row["run_id"]))


async def list_patterns(server: Server) -> List[Dict[str, Any]]:
    """The current version of each simulation that can run, by name: its `simulation`,
    `version` and `pattern`.

    Args:
        server: The server.
    """
    query = (
        sa.select(versions.c.simulation, versions.c.version, versions.c.pattern)
        .join(
            simulations,
            sa.and_(
                versions.c.simulation == simulations.c.name,
                versions.c.version == simulations.c.current_version,
            ),
        )
        .where(simulations.c.deleted_at.is_(None), versions.c.parse_status == "ok")
        .order_by(versions.c.simulation)
    )
    async with server.database.read() as connection:
        return [dict(row) for row in (await connection.execute(query)).mappings()]


async def live_run(server: Server, run_id: str) -> LiveRun:
    """What the server still holds in memory about a run.

    Args:
        server: The server.
        run_id: The run.

    Raises:
        NotFound: If there is no such run, or its records have been freed.
    """
    row = await run_row(server, run_id)
    live = await server.executor.live(row["run_id"])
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
    # An open page asks each second, and a run can have many. A change that is stored
    # stays as it is, so only the later ones are read
    known = server.changes.setdefault(row["run_id"], [])
    server.changes.move_to_end(row["run_id"])
    while len(server.changes) > _KEPT_CHANGES:
        server.changes.popitem(last=False)
    query = (
        sa.select(param_changes)
        .where(param_changes.c.run_id == row["run_id"])
        .order_by(param_changes.c.change_id)
    )
    if known:
        query = query.where(param_changes.c.change_id > known[-1].change_id)
    async with server.database.read() as connection:
        rows = (await connection.execute(query)).mappings().all()
    made = [schemas.ParamChange(**change) for change in rows]
    # Another request can have added some of them during the read
    last = known[-1].change_id if known else None
    known += [one for one in made if last is None or one.change_id > last]
    return list(known)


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
    if row["status"] in ACTIVE:
        # A worker sends the last lines every few seconds, and the whole log each minute
        live = await server.executor.live(row["run_id"])
        if live is not None and live.log is not None and tail <= LOG_LINES:
            return "\n".join(live.log[-tail:])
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
    counts = (
        sa.select(runs.c.status, sa.func.count())
        .where(runs.c.status.in_(ACTIVE))
        .group_by(runs.c.status)
    )
    active: Dict[str, int] = {}
    workers, places = None, 0
    database: schemas.State = "ok"
    storage: schemas.State = "ok"
    try:
        async with server.database.read() as connection:
            active = {
                status: count for status, count in await connection.execute(counts)
            }
            workers, places = await server.executor.capacity(connection)
    except Exception:  # any error means it cannot be used
        database = "error"
    try:
        # One look at a time, for everyone who asks: on a storage that does not answer,
        # each would keep a thread
        if server.storage_look is None or server.storage_look.done():
            look = asyncio.to_thread(server.storage.check)
            server.storage_look = asyncio.create_task(look)
        await asyncio.wait_for(asyncio.shield(server.storage_look), 5.0)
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
        active_runs=sum(active.get(status, 0) for status in WITH_PROCESS),
        queued_runs=active.get("queued", 0),
        max_runs=places,
        workers=workers,
    )


def _evaluation(row: Mapping[str, Any]) -> Dict[str, Any]:
    status = row["status"]
    if status == "open" and row["run_status"] in ("queued", "starting"):
        status = "waiting to start"
    return {**row, "evaluation_id": row["run_id"], "status": status}


async def list_evaluations(
    server: Server, simulation: Optional[str] = None, limit: int = 50
) -> List[schemas.EvaluationSummary]:
    """Evaluations of AI agents, newest first.

    Args:
        server: The server.
        simulation: Only those of this simulation.
        limit: How many at most.
    """
    limit = max(1, min(limit, MAX_RUNS_LISTED))
    async with server.database.read() as connection:
        rows = await evaluation_tables.newest(connection, simulation, limit)
    return [schemas.EvaluationSummary(**_evaluation(row)) for row in rows]


async def get_evaluation(
    server: Server, evaluation_id: str
) -> schemas.EvaluationDetail:
    """An evaluation with its score and every call of the agent.

    Args:
        server: The server.
        evaluation_id: The evaluation.

    Raises:
        NotFound: If there is no such evaluation.
    """
    key = run_key(evaluation_id)
    async with server.database.read() as connection:
        row = await evaluation_tables.get(connection, key)
        if row is None:
            raise NotFound(f"there is no evaluation {evaluation_id!r}")
        calls = await evaluation_tables.calls_of(connection, key)
    return schemas.EvaluationDetail(
        **_evaluation(row),
        task=row["block"]["task"],
        history=[schemas.EvaluationCall(**one) for one in calls],
    )


async def list_secrets(server: Server) -> schemas.SecretList:
    """Every secret by name, without its value.

    Args:
        server: The server.
    """
    reason = server.secrets.cannot_change
    return schemas.SecretList(
        secrets=[
            schemas.Secret(
                name=one.name,
                simulations=list(one.simulations),
                created_at=one.created_at,
                updated_at=one.updated_at,
                updated_by=one.updated_by,
            )
            for one in await server.secrets.list()
        ],
        can_change=reason is None,
        reason=reason,
    )
