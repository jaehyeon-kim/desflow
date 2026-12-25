"""Sends a message to `DESFLOW_FAILURE_URL` for each run that failed."""

import asyncio
import logging
import urllib.request
from datetime import timedelta
from typing import Any, Dict, Set

from desflow.server import repositories
from desflow.server.child import protocol
from desflow.server.db import Database, utc_now

logger = logging.getLogger(__name__)

NOTICE_EVERY = 5.0
# How long after a run's end its notice is still tried
TRY_FOR = timedelta(hours=1)
_LIMIT = 10.0


class FailureNotices:
    """Sends the notices.

    Args:
        url: Where they go. It can hold a token, so it is never logged.
        database: The server's database.
    """

    def __init__(self, url: str, database: Database):
        self._url = url
        self._database = database
        # The runs whose notice has failed once, which is logged once
        self._failing: Set[str] = set()

    async def send_new(self) -> None:
        """Sends a notice for each run that ended as `failed` or `lost` without a stop
        request and has none yet."""
        since = utc_now() - TRY_FOR
        async with self._database.read() as connection:
            rows = await repositories.failed_without_notice(connection, since)
        for run_id in self._failing - {row["run_id"] for row in rows}:
            logger.warning("Run %s: its failure notice was given up", run_id)
            self._failing.discard(run_id)
        for row in rows:
            run_id = row["run_id"]
            try:
                await asyncio.to_thread(_post, self._url, notice(row))
            except Exception as exc:
                if run_id not in self._failing:
                    self._failing.add(run_id)
                    logger.warning(
                        "Run %s: its failure notice was not delivered (%s) and is "
                        "tried again for an hour",
                        run_id,
                        type(exc).__name__,
                    )
                continue
            self._failing.discard(run_id)
            async with self._database.write() as work:
                values = {"failure_sent_at": utc_now()}
                await repositories.update_run(work.connection, run_id, values)


def notice(run: Dict[str, Any]) -> Dict[str, Any]:
    """The body of a run's notice. It leaves the error of a failed run out, because the
    log lines in it can hold data that should not leave the server. The error of a lost
    run is desflow's own text.

    Args:
        run: The run's row, with the name of its schedule.
    """
    ended = (
        f"was lost: {run['error']}"
        if run["status"] == "lost"
        else (
            f"failed with exit code {run['exit_code']}"
            if run["exit_code"] is not None
            else "failed to start"
        )
    )
    of = f" of schedule {run['schedule']}" if run["schedule"] else ""
    names = ("run_id", "simulation", "version", "status", "exit_code", "schedule")
    times = ("scheduled_for", "started_at", "ended_at")
    return {
        **{name: run[name] for name in names},
        **{name: run[name] and run[name].isoformat() for name in times},
        "text": f"Run {run['run_id']} of simulation {run['simulation']}{of} {ended}.",
    }


def _post(url: str, body: Dict[str, Any]) -> None:
    request = urllib.request.Request(
        url,
        data=protocol.encode(body),
        headers={"Content-Type": "application/json", "User-Agent": "desflow"},
    )
    # An answer outside the 200s raises
    with urllib.request.urlopen(request, timeout=_LIMIT):
        pass
