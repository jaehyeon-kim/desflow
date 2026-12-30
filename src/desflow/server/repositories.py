"""The SQL the services write with. It holds no rules: a caller checks first."""

from datetime import datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from desflow.server import db
from desflow.server.db import (
    param_changes,
    run_messages,
    runs,
    schedules,
    simulations,
    versions,
)
from desflow.server.domain import ACTIVE, WITH_PROCESS

Row = Dict[str, Any]


def _held(query: Any, lock: bool) -> Any:
    """The query, whose rows stay locked until the unit of work ends when `lock` is set.
    SQLite locks the whole file, and SQLAlchemy writes nothing for it."""
    return query.with_for_update() if lock else query


async def _one(connection: AsyncConnection, query: Any) -> Optional[Row]:
    row = (await connection.execute(query)).mappings().first()
    return None if row is None else dict(row)


async def _all(connection: AsyncConnection, query: Any) -> List[Row]:
    return [dict(row) for row in (await connection.execute(query)).mappings()]


# Simulations and their versions


async def get_simulation(connection: AsyncConnection, name: str) -> Optional[Row]:
    """A simulation's row, deleted ones included, or None.

    Args:
        connection: The connection of a unit of work.
        name: The simulation.
    """
    return await _one(
        connection, sa.select(simulations).where(simulations.c.name == name)
    )


async def live_simulations(connection: AsyncConnection) -> List[str]:
    """The names of the simulations that are not deleted.

    Args:
        connection: The connection of a unit of work.
    """
    query = sa.select(simulations.c.name).where(simulations.c.deleted_at.is_(None))
    return list((await connection.execute(query)).scalars())


async def save_simulation(
    connection: AsyncConnection, name: str, kind: str, version: str, now: datetime
) -> None:
    """Points a simulation at a version, made when it is new and no longer deleted.

    Args:
        connection: The connection of a unit of work.
        name: The simulation.
        kind: Whether it is a file or a folder.
        version: The version it now points at.
        now: The time now.
    """
    values = {"kind": kind, "current_version": version, "updated_at": now}
    changed = await connection.execute(
        sa.update(simulations)
        .where(simulations.c.name == name)
        .values(**values, deleted_at=None)
    )
    if not changed.rowcount:
        await connection.execute(
            sa.insert(simulations).values(name=name, created_at=now, **values)
        )


async def delete_simulation(
    connection: AsyncConnection, name: str, now: datetime, disable: bool
) -> None:
    """Marks a simulation as deleted. Its schedules start nothing until it is back.

    Args:
        connection: The connection of a unit of work.
        name: The simulation.
        now: The time now.
        disable: Whether its schedules are also switched off, and stay so when it is
            back.
    """
    await connection.execute(
        sa.update(simulations)
        .where(simulations.c.name == name)
        .values(deleted_at=now, updated_at=now)
    )
    if not disable:
        return
    await connection.execute(
        sa.update(schedules)
        .where(schedules.c.simulation == name, schedules.c.enabled)
        .values(enabled=False, next_run_at=None, updated_at=now)
    )


async def get_version(
    connection: AsyncConnection, name: str, version: str
) -> Optional[Row]:
    """A version's row, or None.

    Args:
        connection: The connection of a unit of work.
        name: The simulation.
        version: The version's id.
    """
    return await _one(
        connection,
        sa.select(versions).where(
            versions.c.simulation == name, versions.c.version == version
        ),
    )


async def version_numbers(
    connection: AsyncConnection, names: Iterable[str]
) -> Dict[Tuple[str, str], int]:
    """The number of each version of the simulations, by the simulation and the
    version. They count from 1 in the order the server first saw the versions, which
    stays the same because versions are never deleted.

    Args:
        connection: The connection of a unit of work.
        names: The simulations.
    """
    number = sa.func.row_number().over(
        partition_by=versions.c.simulation,
        order_by=(versions.c.detected_at, versions.c.version),
    )
    query = sa.select(versions.c.simulation, versions.c.version, number).where(
        versions.c.simulation.in_(sorted(set(names)))
    )
    return {(row[0], row[1]): row[2] for row in await connection.execute(query)}


async def recent_runs(
    connection: AsyncConnection, names: Iterable[str], count: int
) -> Dict[str, List[Row]]:
    """The newest runs of each simulation, newest first.

    Args:
        connection: The connection of a unit of work.
        names: The simulations.
        count: How many for each at most.
    """
    newer = runs.alias()
    # The number of the oldest run that is given. It is read from the index of the
    # numbers, so the time does not grow with the runs of a simulation
    first = (
        sa.select(newer.c.number)
        .where(newer.c.simulation == simulations.c.name)
        .order_by(newer.c.number.desc())
        .limit(1)
        .offset(count - 1)
        .correlate(simulations)
        .scalar_subquery()
    )
    columns = (runs.c.simulation, runs.c.run_id, runs.c.number, runs.c.status)
    query = (
        sa.select(*columns, runs.c.ended_at)
        .select_from(simulations)
        .join(
            runs,
            sa.and_(
                runs.c.simulation == simulations.c.name,
                runs.c.number >= sa.func.coalesce(first, 0),
            ),
        )
        .where(simulations.c.name.in_(sorted(set(names))))
        .order_by(runs.c.simulation, runs.c.number.desc())
    )
    found: Dict[str, List[Row]] = {}
    for row in await _all(connection, query):
        found.setdefault(row["simulation"], []).append(row)
    return found


async def add_version(
    connection: AsyncConnection,
    name: str,
    version: str,
    files: Mapping[str, str],
    entry: str,
    now: datetime,
) -> None:
    """Adds a version that is still to be inspected.

    Args:
        connection: The connection of a unit of work.
        name: The simulation.
        version: The version's id.
        files: The hash of each file by its path.
        entry: The file a run starts from.
        now: The time now.
    """
    await connection.execute(
        sa.insert(versions).values(
            simulation=name,
            version=version,
            files=dict(files),
            entry_file=entry,
            parse_status="pending",
            detected_at=now,
        )
    )


async def save_inspection(
    connection: AsyncConnection, name: str, version: str, values: Mapping[str, Any]
) -> None:
    """Replaces what a version's inspection found.

    Args:
        connection: The connection of a unit of work.
        name: The simulation.
        version: The version's id.
        values: The values by column; a column left out is emptied.
    """
    empty = dict.fromkeys(
        (
            "parse_error",
            "sim_id",
            "factor",
            "until_seconds",
            "registry_paths",
            "explain",
            "pattern",
            "evaluation",
            "parsed_at",
        )
    )
    await connection.execute(
        sa.update(versions)
        .where(versions.c.simulation == name, versions.c.version == version)
        .values(**{**empty, **values})
    )


async def versions_to_inspect(connection: AsyncConnection) -> List[Row]:
    """The versions a starting server inspects: those still pending, and each current
    one whose inspection failed, which can come from the environment.

    Args:
        connection: The connection of a unit of work.
    """
    current = sa.and_(
        versions.c.parse_status == "error",
        versions.c.version == simulations.c.current_version,
        simulations.c.deleted_at.is_(None),
    )
    return await _all(
        connection,
        sa.select(versions.c.simulation, versions.c.version)
        .join(simulations, simulations.c.name == versions.c.simulation)
        .where(sa.or_(versions.c.parse_status == "pending", current)),
    )


async def graphs_without_services(connection: AsyncConnection) -> List[Row]:
    """The current versions whose stored graph comes from a server before 1.6.0, which
    did not record the service of each task.

    Args:
        connection: The connection of a unit of work.
    """
    rows = await _all(
        connection,
        sa.select(versions.c.simulation, versions.c.version, versions.c.explain)
        .join(
            simulations,
            sa.and_(
                simulations.c.name == versions.c.simulation,
                simulations.c.current_version == versions.c.version,
            ),
        )
        .where(versions.c.parse_status == "ok", simulations.c.deleted_at.is_(None)),
    )
    return [
        row
        for row in rows
        if row["explain"] is not None
        and any("service" not in node for node in row["explain"]["graph"]["nodes"])
    ]


# Schedules


async def get_schedule(
    connection: AsyncConnection, schedule_id: int, lock: bool = False
) -> Optional[Row]:
    """A schedule's row, or None.

    Args:
        connection: The connection of a unit of work.
        schedule_id: The schedule.
        lock: Whether the row stays locked, for a change that follows.
    """
    query = sa.select(schedules).where(schedules.c.schedule_id == schedule_id)
    return await _one(connection, _held(query, lock))


async def schedule_named(connection: AsyncConnection, name: str) -> Optional[Row]:
    """The schedule with a name, or None.

    Args:
        connection: The connection of a unit of work.
        name: The schedule's name.
    """
    return await _one(connection, sa.select(schedules).where(schedules.c.name == name))


async def due_schedules(connection: AsyncConnection, now: datetime) -> List[Row]:
    """The enabled schedules whose next due time has come, without those of a deleted
    simulation. PostgreSQL keeps the rows
    locked until the unit of work ends; SQLite locks the whole file.

    Args:
        connection: The connection of a unit of work.
        now: The time now.
    """
    return await _all(
        connection,
        sa.select(schedules)
        .where(
            schedules.c.enabled,
            schedules.c.next_run_at <= now,
            schedules.c.simulation.not_in(
                sa.select(simulations.c.name).where(
                    simulations.c.deleted_at.is_not(None)
                )
            ),
        )
        .order_by(schedules.c.next_run_at)
        .with_for_update(),
    )


async def add_schedule(connection: AsyncConnection, values: Mapping[str, Any]) -> int:
    """Adds a schedule and gives its id.

    Args:
        connection: The connection of a unit of work.
        values: The values by column.
    """
    added = await connection.execute(sa.insert(schedules).values(**values))
    key = added.inserted_primary_key
    assert key is not None  # the table has one
    return key[0]


async def update_schedule(
    connection: AsyncConnection, schedule_id: int, values: Mapping[str, Any]
) -> None:
    """Writes values into a schedule's row.

    Args:
        connection: The connection of a unit of work.
        schedule_id: The schedule.
        values: The values by column.
    """
    await connection.execute(
        sa.update(schedules)
        .where(schedules.c.schedule_id == schedule_id)
        .values(**values)
    )


async def delete_schedule(connection: AsyncConnection, schedule_id: int) -> None:
    """Deletes a schedule. Its runs stay, without it.

    Args:
        connection: The connection of a unit of work.
        schedule_id: The schedule.
    """
    await connection.execute(
        sa.delete(schedules).where(schedules.c.schedule_id == schedule_id)
    )


# Runs


async def add_run(connection: AsyncConnection, values: Mapping[str, Any]) -> int:
    """Adds a run, and gives its number among the runs of its simulation.

    Args:
        connection: The connection of a unit of work.
        values: The values by column, without the number.
    """
    simulation = simulations.c.name == values["simulation"]
    # The update holds the row, so two runs never read the same number
    await connection.execute(
        sa.update(simulations)
        .where(simulation)
        .values(run_count=simulations.c.run_count + 1)
    )
    count = sa.select(simulations.c.run_count).where(simulation)
    number = (await connection.execute(count)).scalar_one()
    await connection.execute(sa.insert(runs).values(**values, number=number))
    return number


async def get_run(
    connection: AsyncConnection, run_id: str, lock: bool = False
) -> Optional[Row]:
    """A run's row, or None.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
        lock: Whether the row stays locked, for a change that depends on its status.
    """
    query = sa.select(runs).where(runs.c.run_id == run_id)
    return await _one(connection, _held(query, lock))


async def run_with_key(connection: AsyncConnection, key: str) -> Optional[Row]:
    """The run a caller's `request_key` started, or None.

    Args:
        connection: The connection of a unit of work.
        key: The `request_key`.
    """
    return await _one(connection, sa.select(runs).where(runs.c.request_key == key))


async def update_run(
    connection: AsyncConnection,
    run_id: str,
    values: Mapping[str, Any],
    status: Optional[str] = None,
) -> bool:
    """Writes values into a run's row.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
        values: The values by column.
        status: The status it must still have, when given.

    Returns:
        bool: Whether the row was there with that status.
    """
    query = sa.update(runs).where(runs.c.run_id == run_id).values(**values)
    if status is not None:
        query = query.where(runs.c.status == status)
    return bool((await connection.execute(query)).rowcount)


def _held_by(run_id: str, worker_id: Optional[str]) -> Any:
    """The condition that a run is active and has its process in this worker, or in the
    server when the id is None."""
    return sa.and_(
        runs.c.run_id == run_id,
        runs.c.worker_id == worker_id,
        runs.c.status.in_(WITH_PROCESS),
    )


async def hold_run(
    connection: AsyncConnection, run_id: str, worker_id: Optional[str]
) -> bool:
    """Whether an active run is still this process's, whose row then stays locked until
    the unit of work ends.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
        worker_id: The worker, or None for the server.
    """
    query = sa.select(runs.c.run_id).where(_held_by(run_id, worker_id))
    return (await connection.execute(_held(query, True))).first() is not None


async def update_held(
    connection: AsyncConnection,
    run_id: str,
    worker_id: Optional[str],
    values: Mapping[str, Any],
) -> bool:
    """Writes values into the row of an active run of this process, and into no other.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
        worker_id: The worker, or None for the server.
        values: The values by column.
    """
    query = sa.update(runs).where(_held_by(run_id, worker_id)).values(**values)
    return bool((await connection.execute(query)).rowcount)


async def next_queued(connection: AsyncConnection) -> Optional[Row]:
    """The queued run to start next: the oldest, by the time it was scheduled for or
    else the time it was made, without those that wait for another run of their
    schedule.

    Args:
        connection: The connection of a unit of work.
    """
    other = runs.alias()
    waits = sa.and_(
        runs.c.one_at_a_time,
        sa.exists().where(
            other.c.schedule_id == runs.c.schedule_id,
            other.c.status.in_(WITH_PROCESS),
        ),
    )
    return await _one(
        connection,
        sa.select(runs)
        .where(runs.c.status == "queued", sa.not_(waits))
        .order_by(
            sa.func.coalesce(runs.c.scheduled_for, runs.c.created_at), runs.c.created_at
        )
        .limit(1),
    )


async def active_runs_of(connection: AsyncConnection, schedule_id: int) -> List[Row]:
    """The runs of a schedule that have not ended. PostgreSQL keeps the rows locked until
    the unit of work ends.

    Args:
        connection: The connection of a unit of work.
        schedule_id: The schedule.
    """
    query = sa.select(runs).where(
        runs.c.schedule_id == schedule_id, runs.c.status.in_(ACTIVE)
    )
    return await _all(connection, _held(query.order_by(runs.c.run_id), True))


async def has_run_for(
    connection: AsyncConnection, schedule_id: int, moment: datetime
) -> bool:
    """Whether a due time of a schedule already has its run.

    Args:
        connection: The connection of a unit of work.
        schedule_id: The schedule.
        moment: The due time.
    """
    query = sa.select(runs.c.run_id).where(
        runs.c.schedule_id == schedule_id, runs.c.scheduled_for == moment
    )
    return (await connection.execute(query)).first() is not None


async def mark_lost(
    connection: AsyncConnection,
    now: datetime,
    error: str,
    worker_id: Optional[str] = None,
    *,
    everyone: bool = False,
) -> int:
    """Ends every run that has its process in a worker, or in a server, according to its
    row, as `lost`.

    Args:
        connection: The connection of a unit of work.
        now: The time now.
        error: The error each of them gets.
        worker_id: The worker, or None for the server.
        everyone: Whether to end the runs of the server and of every worker.
    """
    held = sa.true() if everyone else runs.c.worker_id == worker_id
    changed = await connection.execute(
        sa.update(runs)
        .where(runs.c.status.in_(WITH_PROCESS), held)
        .values(status="lost", ended_at=now, error=error)
    )
    return changed.rowcount


async def add_changes(connection: AsyncConnection, rows: List[Row]) -> None:
    """Adds parameter changes, in their order.

    Args:
        connection: The connection of a unit of work.
        rows: The changes, each with its values by column.
    """
    if rows:
        await connection.execute(sa.insert(param_changes), rows)


async def has_change(connection: AsyncConnection, row: Row) -> bool:
    """Whether a parameter change is stored already.

    Args:
        connection: The connection of a unit of work.
        row: The change, as `add_changes` takes it.
    """
    same = [param_changes.c[name] == row[name] for name in ("run_id", "path")]
    same.append(param_changes.c.key.is_not_distinct_from(row.get("key")))
    query = sa.select(param_changes.c.change_id).where(
        *same,
        param_changes.c.applied_at == row["applied_at"],
        param_changes.c.sim_ts == row["sim_ts"],
    )
    return (await connection.execute(query.limit(1))).first() is not None


async def failed_without_notice(
    connection: AsyncConnection, since: datetime
) -> List[Row]:
    """The runs that ended as `failed` or `lost` since a time, without a stop request
    and without a notice, with the name of their schedule.

    Args:
        connection: The connection of a unit of work.
        since: The earliest end of a run it gives.
    """
    return await _all(
        connection,
        sa.select(runs, schedules.c.name.label("schedule"))
        .outerjoin(schedules, schedules.c.schedule_id == runs.c.schedule_id)
        .where(
            runs.c.status.in_(("failed", "lost")),
            runs.c.stop_requested_at.is_(None),
            runs.c.failure_sent_at.is_(None),
            runs.c.ended_at >= since,
        )
        .order_by(runs.c.ended_at),
    )


async def active_runs(connection: AsyncConnection) -> List[Row]:
    """What tells how each run that has not ended is doing.

    Args:
        connection: The connection of a unit of work.
    """
    names = ("run_id", "status", "started_at", "last_step_at")
    query = sa.select(*(runs.c[name] for name in names))
    return await _all(connection, query.where(runs.c.status.in_(ACTIVE)))


async def ended_since(connection: AsyncConnection, since: datetime) -> List[Row]:
    """The id, the status and the end of each run that ended since a time.

    Args:
        connection: The connection of a unit of work.
        since: The earliest end it gives.
    """
    query = sa.select(runs.c.run_id, runs.c.status, runs.c.ended_at)
    return await _all(connection, query.where(runs.c.ended_at >= since))


async def old_runs(
    connection: AsyncConnection, before: datetime, simulation: Optional[str]
) -> List[Row]:
    """The id and simulation of each run that ended before a time, oldest first.

    Args:
        connection: The connection of a unit of work.
        before: The time.
        simulation: Only the runs of this simulation, when given.
    """
    query = (
        sa.select(runs.c.run_id, runs.c.simulation)
        .where(runs.c.ended_at < before, runs.c.status.not_in(ACTIVE))
        .order_by(runs.c.ended_at)
    )
    if simulation is not None:
        query = query.where(runs.c.simulation == simulation)
    return await _all(connection, query)


async def delete_run(connection: AsyncConnection, run_id: str) -> None:
    """Deletes a run that has ended, and its parameter changes and messages with it.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
    """
    deleted = await connection.execute(
        sa.delete(runs).where(runs.c.run_id == run_id, runs.c.status.not_in(ACTIVE))
    )
    if deleted.rowcount:
        await connection.execute(
            sa.delete(run_messages).where(run_messages.c.run_id == run_id)
        )


async def statuses(
    connection: AsyncConnection, run_ids: Iterable[str]
) -> Dict[str, str]:
    """The status of each of the runs that has a row.

    Args:
        connection: The connection of a unit of work.
        run_ids: The runs.
    """
    query = sa.select(runs.c.run_id, runs.c.status).where(
        runs.c.run_id.in_(list(run_ids))
    )
    return {run_id: status for run_id, status in await connection.execute(query)}


# Secrets


async def secrets(connection: AsyncConnection) -> List[Row]:
    """Every secret by name, encrypted.

    Args:
        connection: The connection of a unit of work.
    """
    return await _all(connection, sa.select(db.secrets).order_by(db.secrets.c.name))


async def save_secret(
    connection: AsyncConnection, values: Mapping[str, Any], new: bool = False
) -> None:
    """Adds a secret, or changes some of its columns.

    Args:
        connection: The connection of a unit of work.
        values: The values by column, with the name.
        new: Whether it is added.
    """
    if new:
        await connection.execute(sa.insert(db.secrets).values(**values))
        return
    await connection.execute(
        sa.update(db.secrets)
        .where(db.secrets.c.name == values["name"])
        .values(**values)
    )


async def delete_secret(connection: AsyncConnection, name: str) -> bool:
    """Deletes a secret, and says whether there was one.

    Args:
        connection: The connection of a unit of work.
        name: The secret.
    """
    gone = await connection.execute(
        sa.delete(db.secrets).where(db.secrets.c.name == name)
    )
    return bool(gone.rowcount)


async def failed_versions(
    connection: AsyncConnection, names: Iterable[str]
) -> List[Row]:
    """The current versions of these simulations that could not be read.

    Args:
        connection: The connection of a unit of work.
        names: The simulations.
    """
    query = (
        sa.select(versions.c.simulation, versions.c.version)
        .join(
            simulations,
            sa.and_(
                simulations.c.name == versions.c.simulation,
                simulations.c.current_version == versions.c.version,
            ),
        )
        .where(
            versions.c.parse_status == "error",
            simulations.c.deleted_at.is_(None),
            simulations.c.name.in_(sorted(set(names))),
        )
    )
    return await _all(connection, query)
