"""Runs a call of a connector in a thread that the end of the process does not wait
for."""

import asyncio
import contextvars
import os
import queue
import threading
from typing import Any, Callable, Coroutine, List

# How long a thread waits for its next call before it ends, in seconds
_KEEP = 5.0


class _Worker:
    """A daemon thread that makes one call after another.

    To start a thread takes longer than a small request, so one that has done its call
    waits a moment for the next.
    """

    idle: List["_Worker"] = []
    """The threads that wait for a call. A list is safe between threads, because `append`,
    `pop` and `remove` are each one step."""

    def __init__(self) -> None:
        self._calls: "queue.SimpleQueue[Callable[[], None]]" = queue.SimpleQueue()
        threading.Thread(
            target=self._work, daemon=True, name="desflow-connector"
        ).start()

    @classmethod
    def call(cls, function: Callable[[Callable[[], None]], None]) -> None:
        """Has a waiting thread, or a new one, make a call.

        Args:
            function: The call. It gets a function to call when the thread is free again.
        """
        try:
            worker = cls.idle.pop()
        except IndexError:
            worker = cls()
        worker._calls.put(lambda: function(lambda: cls.idle.append(worker)))

    def _work(self) -> None:
        while True:
            try:
                self._calls.get(timeout=_KEEP)()
            except queue.Empty:
                try:
                    self.idle.remove(self)
                except ValueError:
                    continue  # it was just taken for a call, which comes now
                return


if hasattr(os, "register_at_fork"):
    # A forked process has the list and none of its threads
    os.register_at_fork(after_in_child=_Worker.idle.clear)


async def run_in_daemon_thread(function: Callable[..., Any], *args: Any) -> Any:
    """Runs `function(*args)` in a daemon thread and waits for its result.

    `asyncio.to_thread` uses the loop's executor, whose threads Python joins when the
    process ends. A call that never answers, such as a request to a service that
    accepts the connection and says nothing, would keep the process from ending after
    the run has stopped waiting for it. A daemon thread does not.

    Args:
        function: The blocking call.
        *args: Its arguments.

    Returns:
        Any: What `function` returns.

    Raises:
        Exception: What `function` raises.
    """
    loop = asyncio.get_running_loop()
    done: asyncio.Future = loop.create_future()
    context = contextvars.copy_context()

    def settle(result: Any, error: BaseException | None) -> None:
        if done.done():
            return  # the wait was cancelled
        if error is not None:
            done.set_exception(error)
        else:
            done.set_result(result)

    def work(is_free: Callable[[], None]) -> None:
        result, error = None, None
        try:
            result = context.run(function, *args)
        except BaseException as exc:
            error = exc
        is_free()  # before the result, so that the next call finds this thread
        try:
            loop.call_soon_threadsafe(settle, result, error)
        except RuntimeError:
            pass  # the loop has closed

    _Worker.call(work)
    return await done


def run_apart(function: Callable[[], Coroutine[Any, Any, Any]]) -> Any:
    """Runs a coroutine in an event loop of its own, in a thread of its own, and waits for
    its result, because the caller can be inside a running loop, as in a notebook.

    Args:
        function: Makes the coroutine.

    Returns:
        Any: What the coroutine returns.

    Raises:
        BaseException: What the coroutine raises.
    """
    results: List[Any] = []
    errors: List[BaseException] = []

    def work() -> None:
        try:
            results.append(asyncio.run(function()))
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=work, daemon=True, name="desflow-read")
    thread.start()
    thread.join()
    if errors:
        raise errors[0]
    return results[0]
