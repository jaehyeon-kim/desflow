"""The threads in which connectors make calls that block."""

import asyncio
import multiprocessing
import sys
import threading
import time

import pytest

from desflow.connectors import _threads
from desflow.connectors._threads import run_in_daemon_thread


@pytest.fixture(autouse=True)
def no_idle_threads():
    """Each test starts without a thread that an earlier one left waiting."""
    _threads._Worker.idle.clear()


def test_calls_that_follow_each_other_share_one_thread():
    async def main():
        return {await run_in_daemon_thread(threading.get_ident) for _ in range(50)}

    assert len(asyncio.run(main())) == 1


def test_a_call_that_hangs_does_not_hold_up_the_next():
    free = threading.Event()

    async def main():
        hangs = asyncio.ensure_future(run_in_daemon_thread(free.wait))
        await asyncio.sleep(0.05)
        others = [run_in_daemon_thread(threading.get_ident) for _ in range(3)]
        found = await asyncio.wait_for(asyncio.gather(*others), 5)
        assert not hangs.done()
        free.set()
        assert await hangs
        return found

    assert len(asyncio.run(main())) == 3


def test_an_error_reaches_the_caller_and_the_thread_goes_on():
    async def main():
        first = await run_in_daemon_thread(threading.get_ident)
        with pytest.raises(ZeroDivisionError):
            await run_in_daemon_thread(lambda: 1 / 0)
        assert await run_in_daemon_thread(threading.get_ident) == first

    asyncio.run(main())


def test_a_thread_without_calls_ends(monkeypatch):
    monkeypatch.setattr(_threads, "_KEEP", 0.05)

    async def main():
        await run_in_daemon_thread(threading.get_ident)
        (worker,) = _threads._Worker.idle
        limit = time.monotonic() + 5
        while _threads._Worker.idle and time.monotonic() < limit:
            await asyncio.sleep(0.01)
        assert worker not in _threads._Worker.idle
        # The next call gets a new thread
        assert await run_in_daemon_thread(int, "7") == 7

    asyncio.run(main())


def test_no_call_is_lost_when_threads_end_all_the_time(monkeypatch):
    """A thread can be taken for a call at the moment in which it ends."""
    monkeypatch.setattr(_threads, "_KEEP", 0.0001)

    async def main():
        for number in range(2000):
            assert await run_in_daemon_thread(int, number) == number
            if number % 3 == 0:
                await asyncio.sleep(0.0001)

    asyncio.run(asyncio.wait_for(main(), 60))


def _call_in_a_fork(answers):
    answers.put(asyncio.run(run_in_daemon_thread(int, "7")))


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no fork")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_process_does_not_wait_for_the_threads_of_its_parent():
    asyncio.run(run_in_daemon_thread(int, "1"))
    assert _threads._Worker.idle
    context = multiprocessing.get_context("fork")
    answers = context.SimpleQueue()
    child = context.Process(target=_call_in_a_fork, args=(answers,))
    child.start()
    child.join(20)
    try:
        assert child.exitcode == 0
        assert answers.get() == 7
    finally:
        child.kill()
