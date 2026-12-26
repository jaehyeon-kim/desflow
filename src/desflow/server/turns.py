"""Lets the calls that change one run take turns."""

import asyncio
from typing import Any, Dict, List


class Turns:
    """A lock for each run that somebody waits for."""

    def __init__(self) -> None:
        self._turns: Dict[str, List[Any]] = {}

    def turn(self, run_id: str) -> "_Turn":
        """One turn, for an `async with`, so that two calls at once do not both pass a
        check that only one may.

        Args:
            run_id: The run.
        """
        return _Turn(self._turns, run_id)

    def is_taken(self, run_id: str) -> bool:
        """Whether a call has the turn of a run, or waits for it.

        Args:
            run_id: The run.
        """
        return run_id in self._turns


class _Turn:
    def __init__(self, turns: Dict[str, List[Any]], run_id: str):
        self._turns = turns
        self._run_id = run_id

    async def __aenter__(self) -> None:
        held = self._turns.setdefault(self._run_id, [asyncio.Lock(), 0])
        held[1] += 1
        try:
            await held[0].acquire()
        except BaseException:
            self._leave(held)
            raise

    async def __aexit__(self, *error: Any) -> None:
        held = self._turns[self._run_id]
        held[0].release()
        self._leave(held)

    def _leave(self, held: List[Any]) -> None:
        held[1] -= 1
        if not held[1]:
            del self._turns[self._run_id]
