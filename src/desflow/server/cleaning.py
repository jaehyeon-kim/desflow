"""Deletes old runs, for `desflow clean`. It works while the server runs."""

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Optional

from desflow.server import repositories
from desflow.server.config import Settings
from desflow.server.db import open_database
from desflow.server.storage import RUNS, open_storage


@dataclass
class OldRuns:
    """The runs of one simulation that would be deleted.

    Attributes:
        runs: Their ids.
        size: The bytes of their files.
    """

    runs: List[str]
    size: int


async def find_old_runs(
    settings: Settings, before: datetime, simulation: Optional[str]
) -> Dict[str, OldRuns]:
    """The runs that ended before a time, by simulation.

    Args:
        settings: The server's settings.
        before: The time.
        simulation: Only runs of this simulation, or None for all.
    """
    database = open_database(settings.database_url)
    try:
        await database.migrate()
        async with database.read() as connection:
            rows = await repositories.old_runs(connection, before, simulation)
    finally:
        await database.close()
    storage = await asyncio.to_thread(open_storage, settings)
    found: Dict[str, OldRuns] = {}
    for row in rows:
        old = found.setdefault(row["simulation"], OldRuns([], 0))
        old.runs.append(row["run_id"])
        old.size += await asyncio.to_thread(storage.size, f"{RUNS}/{row['run_id']}")
    return found


async def delete_runs(settings: Settings, run_ids: List[str]) -> None:
    """Deletes runs that have ended: the files of each, then its row, so an
    interrupted call is finished by the next one.

    Args:
        settings: The server's settings.
        run_ids: The runs.
    """
    storage = await asyncio.to_thread(open_storage, settings)
    database = open_database(settings.database_url)
    try:
        for run_id in run_ids:
            await asyncio.to_thread(storage.delete_folder, f"{RUNS}/{run_id}")
            async with database.write() as work:
                await repositories.delete_run(work.connection, run_id)
    finally:
        await database.close()
