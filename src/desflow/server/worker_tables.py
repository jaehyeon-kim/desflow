"""The SQL through which the server and its workers talk, which needs PostgreSQL.

The server adds runs and change requests, and tells the workers with `NOTIFY`. A worker
takes runs, answers the requests, reports that it is alive and writes the messages of its
runs. The server reads those, and ends the runs of a worker that no longer reports.
"""

from datetime import datetime
from typing import Any, Collection, Dict, Iterable, List, Mapping, Optional, Set, Tuple

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncConnection

from desflow.server.db import change_requests, run_messages, runs, schedules, workers
from desflow.server.domain import ACTIVE, WITH_PROCESS
from desflow.server.repositories import Row, mark_lost

# The channels of NOTIFY: a queued run can start, and a run has a stop or a change
RUNS_CHANNEL = "desflow_runs"
COMMANDS_CHANNEL = "desflow_commands"
# How long a worker may stay silent, in seconds, before its runs are lost
SILENT_AFTER = 60.0


async def notify(connection: AsyncConnection, channel: str, text: str = "") -> None:
    """Tells the workers something once the transaction is committed.

    Args:
        connection: The connection of a unit of work.
        channel: One of the channels.
        text: What the workers are told, such as a run's id.
    """
    await connection.execute(sa.select(sa.func.pg_notify(channel, text)))


# Runs


async def take_queued(connection: AsyncConnection) -> Tuple[Optional[Row], bool]:
    """The queued run to start next, by the rules of `repositories.next_queued`. Its row
    and its schedule's stay locked, so no other worker takes it or another run of the
    schedule meanwhile.

    Args:
        connection: The connection of a unit of work.

    Returns:
        Tuple[Optional[Row], bool]: The run or None, and whether a run was passed over
            because another process had its schedule locked, so that it can be tried
            again at once.
    """
    other = runs.alias()

    def active(schedule_id: Any) -> Any:
        return sa.exists().where(
            other.c.schedule_id == schedule_id, other.c.status.in_(WITH_PROCESS)
        )

    passed: Set[str] = set()
    locked = False
    while True:
        waits = sa.and_(runs.c.one_at_a_time, active(runs.c.schedule_id))
        query = (
            sa.select(runs)
            .where(
                runs.c.status == "queued",
                runs.c.run_id.not_in(passed),
                sa.not_(waits),
            )
            .order_by(
                sa.func.coalesce(runs.c.scheduled_for, runs.c.created_at),
                runs.c.created_at,
            )
            .limit(1)
            .with_for_update(skip_locked=True, of=runs)
        )
        row = (await connection.execute(query)).mappings().first()
        if row is None:
            return None, locked
        run, schedule_id = dict(row), row["schedule_id"]
        if schedule_id is None:
            return run, locked
        # The scheduler locks the schedule first and its runs second, so waiting here
        # could make the two wait for each other
        schedule = (
            sa.select(schedules.c.schedule_id)
            .where(schedules.c.schedule_id == schedule_id)
            .with_for_update(skip_locked=True, key_share=True)
        )
        if (await connection.execute(schedule)).first() is None:
            passed.add(run["run_id"])
            locked = True
            continue
        # Another worker can have started a run of the schedule since the first query
        if run["one_at_a_time"] and await connection.scalar(
            sa.select(active(schedule_id))
        ):
            passed.add(run["run_id"])
            continue
        return run, locked


async def runs_of_worker(connection: AsyncConnection, worker_id: str) -> Dict[str, str]:
    """The status of each active run of a worker.

    Args:
        connection: The connection of a unit of work.
        worker_id: The worker.
    """
    query = sa.select(runs.c.run_id, runs.c.status).where(
        runs.c.worker_id == worker_id, runs.c.status.in_(WITH_PROCESS)
    )
    return {run_id: status for run_id, status in await connection.execute(query)}


# Workers


async def report_worker(connection: AsyncConnection, values: Mapping[str, Any]) -> None:
    """Records that a worker is alive, by the clock of the database.

    Args:
        connection: The connection of a unit of work.
        values: Its `worker_id`, `host`, `pid`, `max_runs` and `started_at`.
    """
    now = sa.func.clock_timestamp()
    query = insert(workers).values(**values, last_heartbeat=now)
    await connection.execute(
        query.on_conflict_do_update(
            index_elements=[workers.c.worker_id],
            set_={**values, "last_heartbeat": now},
        )
    )


async def hold_worker(connection: AsyncConnection, worker_id: str) -> bool:
    """Keeps a worker's row until the unit of work ends, so that the server either sees
    the run that the worker takes in it, or has removed the worker before.

    Args:
        connection: The connection of a unit of work.
        worker_id: The worker.

    Returns:
        bool: Whether the row is there.
    """
    query = sa.select(workers.c.worker_id).where(workers.c.worker_id == worker_id)
    held = query.with_for_update(read=True)
    return (await connection.execute(held)).first() is not None


async def database_time(connection: AsyncConnection) -> datetime:
    """The clock of the database, by which the workers report.

    Args:
        connection: A connection to the database.
    """
    return (await connection.execute(sa.select(sa.func.clock_timestamp()))).scalar_one()


async def remove_worker(connection: AsyncConnection, worker_id: str) -> None:
    """Forgets a worker that has stopped.

    Args:
        connection: The connection of a unit of work.
        worker_id: The worker.
    """
    await connection.execute(sa.delete(workers).where(workers.c.worker_id == worker_id))


def _silent() -> Any:
    limit = sa.func.clock_timestamp() - sa.func.make_interval(
        0, 0, 0, 0, 0, 0, SILENT_AFTER
    )
    return workers.c.last_heartbeat < limit


async def end_silent_workers(connection: AsyncConnection, now: datetime) -> int:
    """Forgets each worker that has not reported for a while, and ends its runs as
    `lost`.

    Args:
        connection: The connection of a unit of work.
        now: The time now.

    Returns:
        int: How many runs were ended.
    """
    query = sa.select(workers).where(_silent()).with_for_update()
    lost = 0
    for worker in (await connection.execute(query)).mappings().all():
        active = await runs_of_worker(connection, worker["worker_id"])
        error = (
            f"the worker on {worker['host']} has not reported for {SILENT_AFTER:g} s"
        )
        lost += await mark_lost(connection, now, error, worker["worker_id"])
        await end_requests(connection, active)
        await remove_worker(connection, worker["worker_id"])
    if lost:
        await notify(connection, RUNS_CHANNEL)
    return lost


async def worker_capacity(connection: AsyncConnection) -> Tuple[int, int]:
    """How many workers are alive, and how many runs they can have at once together.

    Args:
        connection: A connection to the database.
    """
    query = sa.select(
        sa.func.count(), sa.func.coalesce(sa.func.sum(workers.c.max_runs), 0)
    ).where(sa.not_(_silent()))
    row = (await connection.execute(query)).one()
    return row[0], row[1]


# Change requests


async def add_request(
    connection: AsyncConnection, run_id: str, payload: Mapping[str, Any], now: datetime
) -> int:
    """Adds a change of parameters for a run's worker, and gives its id.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
        payload: The `values` in their order, the `actor` and the `reason`, or the
            `command` for the run of an evaluation.
        now: The time now.
    """
    query = (
        sa.insert(change_requests)
        .values(run_id=run_id, payload=payload, created_at=now)
        .returning(change_requests.c.request_id)
    )
    return (await connection.execute(query)).scalar_one()


async def request_result(
    connection: AsyncConnection, request_id: int
) -> Optional[Dict[str, Any]]:
    """The answer to a request, or None while it has none.

    Args:
        connection: A connection to the database.
        request_id: The request.
    """
    query = sa.select(change_requests.c.result).where(
        change_requests.c.request_id == request_id
    )
    return await connection.scalar(query)


async def open_requests(
    connection: AsyncConnection, run_ids: Collection[str]
) -> List[Row]:
    """The requests without an answer of some runs, in the order they were made.

    Args:
        connection: The connection of a unit of work.
        run_ids: The runs.
    """
    query = (
        sa.select(change_requests)
        .where(
            change_requests.c.run_id.in_(run_ids), change_requests.c.done_at.is_(None)
        )
        .order_by(change_requests.c.request_id)
    )
    return [dict(row) for row in (await connection.execute(query)).mappings()]


async def answer_request(
    connection: AsyncConnection, request_id: int, result: Mapping[str, Any]
) -> None:
    """Stores the answer to a request that has none.

    Args:
        connection: The connection of a unit of work.
        request_id: The request.
        result: The answer, as `Executor.change` gives it.
    """
    await connection.execute(
        sa.update(change_requests)
        .where(
            change_requests.c.request_id == request_id,
            change_requests.c.done_at.is_(None),
        )
        .values(done_at=sa.func.clock_timestamp(), result=result)
    )


async def end_requests(connection: AsyncConnection, run_ids: Collection[str]) -> None:
    """Answers the open requests of runs that have ended.

    Args:
        connection: The connection of a unit of work.
        run_ids: The runs.
    """
    result = {"applied": {}, "rejected": {}, "pending": [], "ended": True}
    await connection.execute(
        sa.update(change_requests)
        .where(
            change_requests.c.run_id.in_(run_ids), change_requests.c.done_at.is_(None)
        )
        .values(done_at=sa.func.clock_timestamp(), result=result)
    )


# Messages of runs


async def add_messages(
    connection: AsyncConnection, rows: Iterable[Tuple[str, int, Mapping[str, Any]]]
) -> None:
    """Adds rows of messages. One that is there already is left as it is: its first
    write was committed, and only the answer to it was lost.

    Args:
        connection: The connection of a unit of work.
        rows: The run, the row's number and its content.
    """
    values = [
        {
            "run_id": run_id,
            "number": number,
            "content": content,
            "written_at": sa.func.clock_timestamp(),
        }
        for run_id, number, content in rows
    ]
    if values:
        query = insert(run_messages).values(values)
        await connection.execute(query.on_conflict_do_nothing())


async def messages_after(
    connection: AsyncConnection, run_id: str, number: int
) -> List[Row]:
    """The rows of messages of a run after a number, oldest first.

    Args:
        connection: A connection to the database.
        run_id: The run.
        number: The number of the last row the reader has, or 0.
    """
    query = (
        sa.select(run_messages.c.number, run_messages.c.content)
        .where(run_messages.c.run_id == run_id, run_messages.c.number > number)
        .order_by(run_messages.c.number)
    )
    return [dict(row) for row in (await connection.execute(query)).mappings()]


async def delete_messages(
    connection: AsyncConnection, run_id: str, numbers: Collection[int]
) -> None:
    """Deletes rows of messages of a run.

    Args:
        connection: The connection of a unit of work.
        run_id: The run.
        numbers: The numbers of the rows.
    """
    await connection.execute(
        sa.delete(run_messages).where(
            run_messages.c.run_id == run_id, run_messages.c.number.in_(numbers)
        )
    )


async def delete_old_messages(connection: AsyncConnection, kept: int) -> None:
    """Deletes the messages of every run that has ended, except the last ones.

    Args:
        connection: The connection of a unit of work.
        kept: How many ended runs keep their messages.
    """
    active = sa.select(runs.c.run_id).where(runs.c.status.in_(ACTIVE))
    newest = (
        sa.select(runs.c.run_id)
        .where(runs.c.ended_at.is_not(None))
        .order_by(runs.c.ended_at.desc())
        .limit(kept)
    )
    await connection.execute(
        sa.delete(run_messages).where(
            run_messages.c.run_id.not_in(active), run_messages.c.run_id.not_in(newest)
        )
    )
