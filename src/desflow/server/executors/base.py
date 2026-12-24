"""What the services need of an executor, whichever process the runs are started from."""

from typing import Any, Dict, List, Optional, Protocol, Tuple

from desflow.server.db import UnitOfWork
from desflow.server.live import LiveRun


class Executor(Protocol):
    """Starts runs, stops them and passes changes to them."""

    async def start(self) -> None:
        """Ends the runs an earlier server left as `lost`, then begins to start
        queued runs."""
        ...

    async def close(self) -> None:
        """Stops every run and waits for it, for the server's shutdown."""
        ...

    def submit(self, work: UnitOfWork) -> None:
        """Has the queued runs looked at once the unit of work is committed.

        Args:
            work: The unit of work that adds a run or ends one.
        """
        ...

    def stop(self, work: UnitOfWork, run_id: str) -> None:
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

    def live(self, run_id: str) -> Optional[LiveRun]:
        """What is held in memory about a run, or None once that is freed.

        Args:
            run_id: The run.
        """
        ...

    def active(self) -> int:
        """How many runs have a process, or are about to have one."""
        ...
