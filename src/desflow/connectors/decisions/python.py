"""Decisions that a Python function answers."""

import asyncio
import inspect
from typing import Any, Callable, Dict, Optional, Set, Tuple

from desflow.connectors._checks import checked_poll
from desflow.connectors._threads import run_in_daemon_thread
from desflow.connectors.decisions.base import Answer, BaseDecisions


class PythonDecisions(BaseDecisions):
    """
    Answers each decision with a function that takes the request and returns the answer.

    An async function runs on the event loop of the decisions. A plain one runs in a
    worker thread, never in the simulation's. An error the function raises is logged,
    and the task's `default` is the answer.
    """

    def __init__(
        self,
        function: Callable[[Dict[str, Any]], Any],
        max_in_flight: int = 1,
        wait_limit: float = 60.0,
    ):
        """
        Keeps the function and its limits.

        Args:
            function: A plain or an async function. It takes the request, a mapping
                with `id`, `key`, `visit`, `task`, `sim_ts` and `send`.
            max_in_flight: How many calls may run at once. The default, 1, calls the
                function for one request after another, so one that keeps state is safe.
            wait_limit: How many real seconds a run at factor 0 waits for an answer
                before it uses the default.

        Raises:
            ValueError: If `function` cannot be called, or a limit has a value it
                cannot take.
        """
        if not callable(function):
            raise ValueError(f"function must be callable, got {function!r}")
        if isinstance(max_in_flight, bool) or not isinstance(max_in_flight, int):
            raise ValueError(f"max_in_flight is a whole number, got {max_in_flight!r}")
        if max_in_flight < 1:
            raise ValueError(f"max_in_flight must be 1 or more, got {max_in_flight}")
        self.function = function
        self.max_in_flight = max_in_flight
        self.wait_limit = checked_poll(wait_limit, "wait_limit")

    async def run(
        self, requests: "asyncio.Queue[Dict[str, Any]]", answer: Answer
    ) -> None:
        """Calls the function for each request.

        Args:
            requests: The requests, in the order the model made them.
            answer: The function that takes each answer.
        """
        free = asyncio.Semaphore(self.max_in_flight)
        calls: Set[asyncio.Task] = set()
        try:
            while True:
                await free.acquire()
                request = await requests.get()
                call = asyncio.create_task(self._call(request, answer))
                calls.add(call)
                call.add_done_callback(calls.discard)
                call.add_done_callback(lambda _: free.release())
        finally:
            for call in calls:
                call.cancel()

    async def _call(self, request: Dict[str, Any], answer: Answer) -> None:
        """Calls the function once and gives its answer or its error."""
        try:
            if inspect.iscoroutinefunction(
                self.function
            ) or inspect.iscoroutinefunction(getattr(self.function, "__call__", None)):
                value = await self.function(request)
            else:
                value, error = await run_in_daemon_thread(self._answer, request)
                if error is not None:
                    raise error
        # Also what is no `Exception`, such as the cancellation of a call the function
        # made, because the task would wait for ever
        except BaseException as error:
            this = asyncio.current_task()
            if this is not None and this.cancelling():
                raise  # the run has ended
            answer(request["id"], error=f"{type(error).__name__}: {error}")
            return
        answer(request["id"], value)

    def _answer(self, request: Dict[str, Any]) -> Tuple[Any, Optional[BaseException]]:
        """The answer of a plain function, or what it raised. A future refuses to carry
        a `StopIteration`, so the error is given as a value."""
        try:
            return self.function(request), None
        except BaseException as error:
            return None, error
