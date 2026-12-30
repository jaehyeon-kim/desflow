"""The SQL of the evaluations. The process that runs a simulation, the server or a worker,
stores what the run reports, and the server the rest."""

from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence

import orjson
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from desflow.server import scoring
from desflow.server.db import evaluation_calls, evaluations, runs, versions
from desflow.server.domain import ENDED

Row = Dict[str, Any]


def _query() -> Any:
    """The evaluations, each with what it needs of its run and of the version."""
    names = ("simulation", "version", "seed", "params", "created_at", "started_at")
    return (
        sa.select(evaluations, runs.c.status.label("run_status"))
        .add_columns(*(runs.c[name] for name in names))
        .add_columns(versions.c.evaluation.label("block"), versions.c.pattern)
        .add_columns(versions.c.registry_paths, versions.c.sim_id)
        .join(runs, runs.c.run_id == evaluations.c.run_id)
        .join(
            versions,
            sa.and_(
                versions.c.simulation == runs.c.simulation,
                versions.c.version == runs.c.version,
            ),
        )
    )


async def add(connection: AsyncConnection, values: Mapping[str, Any]) -> None:
    """Adds an evaluation.

    Args:
        connection: The connection of a unit of work.
        values: Its columns.
    """
    await connection.execute(sa.insert(evaluations).values(**values))


async def get(connection: AsyncConnection, run_id: str) -> Optional[Row]:
    """An evaluation with its run's `run_status`, `seed` and times, and with the `block`,
    the `pattern` and the parameters of its version.

    Args:
        connection: A connection to the database.
        run_id: The run.
    """
    query = _query().where(evaluations.c.run_id == run_id)
    row = (await connection.execute(query)).mappings().first()
    return None if row is None else dict(row)


async def standing(connection: AsyncConnection, run_id: str) -> Optional[Row]:
    """How far the simulation of an evaluation is: `asked`, `seen` and `run_status`, and
    an `observation` that is None when there is none yet. It reads no large column.

    Args:
        connection: A connection to the database.
        run_id: The run.
    """
    query = (
        sa.select(evaluations.c.asked, evaluations.c.seen)
        .add_columns(
            evaluations.c.observation.is_not(None).label("observed"),
            runs.c.status.label("run_status"),
        )
        .join(runs, runs.c.run_id == evaluations.c.run_id)
        .where(evaluations.c.run_id == run_id)
    )
    row = (await connection.execute(query)).mappings().first()
    if row is None:
        return None
    return {**row, "observation": "" if row["observed"] else None}


async def newest(
    connection: AsyncConnection, simulation: Optional[str], limit: int
) -> List[Row]:
    """Evaluations, newest first, as `get` gives each.

    Args:
        connection: A connection to the database.
        simulation: Only those of this simulation, or None for all.
        limit: How many at most.
    """
    query = _query().order_by(runs.c.created_at.desc(), runs.c.run_id.desc())
    if simulation is not None:
        query = query.where(runs.c.simulation == simulation)
    rows = await connection.execute(query.limit(limit))
    return [dict(row) for row in rows.mappings()]


async def unfinished(connection: AsyncConnection) -> List[Row]:
    """The evaluations that can still change, as `get` gives each.

    Args:
        connection: A connection to the database.
    """
    query = _query().where(
        sa.or_(
            evaluations.c.status == "open",
            sa.and_(evaluations.c.status == "answered", evaluations.c.score.is_(None)),
        )
    )
    return [dict(row) for row in (await connection.execute(query)).mappings()]


async def update(
    connection: AsyncConnection, run_id: str, values: Mapping[str, Any]
) -> None:
    """Changes an evaluation.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
        values: The columns to change.
    """
    await connection.execute(
        sa.update(evaluations).where(evaluations.c.run_id == run_id).values(**values)
    )


async def observe(
    connection: AsyncConnection, message: Mapping[str, Any], run_id: str, now: datetime
) -> None:
    """Stores what a run has reported, and the score when it was the end.

    Args:
        connection: The connection of a unit of work.
        message: The message, as `HostedRun` sends it.
        run_id: The run.
        now: The time now.
    """
    row = await get(connection, run_id)
    if row is None or (
        row["seen"] >= message["number"] and row["observation"] is not None
    ):
        return
    data = message["data"]
    values: Row = {
        "seen": message["number"],
        "observation": orjson.dumps(data).decode(),
    }
    if "measured" in message and row["score"] is None and row["status"] == "answered":
        fault = scoring.Planted(row["fault"], row["fault_at"])
        clock = data["start"], data["until"]
        measured = message["measured"]
        points, parts = scoring.score(
            row["block"], fault, row["answer"], clock, measured
        )
        values.update(score=points, parts=parts, measured=measured, ended_at=now)
    await update(connection, run_id, values)


async def add_call(connection: AsyncConnection, values: Mapping[str, Any]) -> None:
    """Adds a call of the agent.

    Args:
        connection: The connection of a unit of work.
        values: Its columns.
    """
    await connection.execute(sa.insert(evaluation_calls).values(**values))


async def calls_of(connection: AsyncConnection, run_id: str) -> Sequence[Any]:
    """The calls of an evaluation, oldest first.

    Args:
        connection: A connection to the database.
        run_id: The run.
    """
    query = (
        sa.select(evaluation_calls)
        .where(evaluation_calls.c.run_id == run_id)
        .order_by(evaluation_calls.c.call_id)
    )
    return (await connection.execute(query)).mappings().all()


def has_ended(row: Mapping[str, Any]) -> bool:
    """Whether the run of an evaluation has ended.

    Args:
        row: The row, as `get` gives it.
    """
    return row["run_status"] in ENDED
