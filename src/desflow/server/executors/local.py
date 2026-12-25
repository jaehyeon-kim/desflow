"""The `local` executor: every run is a child process of the server."""

import asyncio
from typing import Any, Dict, List, Optional, Tuple

from desflow.server.db import UnitOfWork
from desflow.server.live import LiveRun
from desflow.server.runner import Runner
from desflow.server.supervisor import answers_so_far


class LocalExecutor(Runner):
    """Runs simulations in child processes of the server."""

    async def submit(self, work: UnitOfWork) -> None:
        """Has the queued runs looked at once the unit of work is committed.

        Args:
            work: The unit of work that adds a run or ends one.
        """
        work.after_commit(self._wake.set)

    async def stop(self, work: UnitOfWork, run_id: str) -> None:
        """Asks a run to stop once the unit of work is committed.

        Args:
            work: The unit of work that set its status to `stopping`.
            run_id: The run.
        """

        def ask() -> None:
            child = self._children.get(run_id)
            if child is not None:
                child.live.add_status("stopping")
                self._keep(asyncio.create_task(child.stop()))

        work.after_commit(ask)

    async def change(
        self,
        run_id: str,
        values: List[Tuple[str, Any]],
        actor: Optional[str],
        reason: Optional[str],
        wait: float,
    ) -> Dict[str, Any]:
        """Changes parameters of a run; `Executor.change` says how it answers.

        Args:
            run_id: The run.
            values: The new value of each path, in their order.
            actor: Who asked for it.
            reason: Why.
            wait: How many seconds to wait for the run's answers.
        """
        child = self._children.get(run_id)
        if child is None:
            return {"applied": {}, "rejected": {}, "pending": [], "ended": True}
        answers = await child.change(values, actor, reason)
        await asyncio.wait(answers.values(), timeout=wait)
        return answers_so_far(answers)

    async def command(
        self, work: UnitOfWork, run_id: str, command: Dict[str, Any]
    ) -> None:
        """Sends a command to the run of an evaluation once the unit of work is
        committed.

        Args:
            work: The unit of work that gave the command its number.
            run_id: The run.
            command: The command.
        """

        def send() -> None:
            child = self._children.get(run_id)
            if child is not None:
                child.send(command)

        work.after_commit(send)

    async def live(self, run_id: str) -> Optional[LiveRun]:
        """What is held in memory about a run, or None once that is freed.

        Args:
            run_id: The run.
        """
        child = self._children.get(run_id)
        return child.live if child is not None else self._ended.get(run_id)

    async def capacity(self, connection: Any) -> Tuple[Optional[int], int]:
        """How many workers there are, which is None because the server runs the
        simulations itself, and how many runs can be active at once.

        Args:
            connection: A connection to the database.
        """
        return None, self._settings.max_runs
