"""What the services need of an executor, whichever process the runs are started from."""

from typing import Any, Dict, List, Optional, Protocol, Tuple

from sqlalchemy.ext.asyncio import AsyncConnection

from desflow.server.db import UnitOfWork
from desflow.server.live import LiveRun


class Executor(Protocol):
    """Starts runs, stops them and passes changes to them."""

    async def start(self) -> None:
        """Ends the runs an earlier server left as `lost`, then begins to look after
        the runs."""
        ...

    async def close(self) -> None:
        """Ends what the executor does, for the server's shutdown. Runs that are
        processes of the server are stopped."""
        ...

    async def submit(self, work: UnitOfWork) -> None:
        """Has the queued runs looked at once the unit of work is committed.

        Args:
            work: The unit of work that adds a run or ends one.
        """
        ...

    async def stop(self, work: UnitOfWork, run_id: str) -> None:
        """Asks a run to stop once the unit of work is committed.

        Args:
            work: The unit of work that set its status to `stopping`.
            run_id: The run.
        """
        ...

    async def change(
        self,
        run_id: str,
        values: List[Tuple[str, Any]],
        actor: Optional[str],
        reason: Optional[str],
        wait: float,
    ) -> Dict[str, Any]:
        """Changes parameters of a run.

        Args:
            run_id: The run.
            values: Each path and its value, in the order they are applied.
            actor: Who makes the change.
            reason: Why.
            wait: How many seconds to wait for the answers.

        Returns:
            Dict[str, Any]: `applied`, `rejected` and `pending` by path, and `ended`,
                whether the run ended before it answered.
        """
        ...

    async def command(
        self, work: UnitOfWork, run_id: str, command: Dict[str, Any]
    ) -> None:
        """Sends a command to the run of an evaluation once the unit of work is
        committed. The run stores what it saw as the evaluation's observation.

        Args:
            work: The unit of work that gave the command its number.
            run_id: The run.
            command: The command, with its `type` and its `number`.
        """
        ...

    async def live(self, run_id: str) -> Optional[LiveRun]:
        """What is held in memory about a run, or None once that is freed.

        Args:
            run_id: The run.
        """
        ...

    async def capacity(self, connection: AsyncConnection) -> Tuple[Optional[int], int]:
        """How many workers are alive, or None when the server runs the simulations
        itself, and how many runs can be active at once.

        Args:
            connection: A connection to the database.
        """
        ...
