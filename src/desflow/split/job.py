"""The main process of a job: it starts the runs, passes their changes on and ends them.

It stands between the runs, so it sees at once when one of them fails or is gone. The
changes pass through it as bytes that it does not read.
"""

import logging
import multiprocessing
import pickle
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from multiprocessing.connection import wait
from pathlib import Path
from typing import Any, Callable, ContextManager, Dict, List, Optional

from desflow.builder.context import SimulationContext, parts_of
from desflow.builder.daily import has_daily
from desflow.builder.split_checks import SplitRefused
from desflow.loading import NoContextError, is_loading, load_context
from desflow.split.link import ENDED, FAILED, STOP_WAIT, Failure, RunEnd
from desflow.split.windows import Swap, Taken
from desflow.split.worker import Job, run_part

logger = logging.getLogger(__name__)

# Seconds after which the log says which run the others wait for
_LONG_WAIT = 60.0

_NEEDS_A_FILE = (
    "app.split needs the model at the top level of a file, and app.run() under "
    'if __name__ == "__main__"'
)


class SplitFailed(RuntimeError):
    """A run of a job failed, and the others were stopped."""


def job_of(
    context: SimulationContext,
    until: Any = None,
    stop: Any = None,
    drain: Any = None,
    segments: Any = None,
    steps: Optional[bool] = None,
    stats: Optional[str] = None,
    on_unhandled_failure: Optional[str] = None,
    sync: Optional[bool] = None,
    prepare: Optional[Callable[[int], ContextManager[Any]]] = None,
    draws_seed: bool = True,
) -> Job:
    """Checks a split model, and settles what all its runs have to share: the seed and
    the moment that the job starts.

    Args:
        context: The model, which has a split.
        until: As for `SimulationContext.run`.
        stop: As for `SimulationContext.run`, which a split refuses.
        drain: As for `SimulationContext.run`.
        segments: As for `SimulationContext.run`, which a split refuses.
        steps: As for `SimulationContext.run`, which a split refuses.
        stats: The lowest statistics level that the runs keep.
        on_unhandled_failure: As for `SimulationContext.run`.
        sync: As for `SimulationContext.run`.
        prepare: What sets up the log of a run, from its number, for the time it lasts.
        draws_seed: Whether a model without a seed gets one here, which the log names.
            Otherwise it has 0 until another part of the job gives it.

    Returns:
        Job: What each run is given.

    Raises:
        SplitRefused: If the model cannot be split as it says. A blueprint raises a
            `BlueprintError` that names the line.
    """
    defaults = parts_of(context).defaults
    assert defaults.split is not None  # the caller checked it
    until = defaults.until if until is None else until
    context._check_split(
        defaults.split,
        until,
        defaults.stop if stop is None else stop,
        defaults.segments if segments is None else segments,
        defaults.steps if steps is None else steps,
    )
    if defaults.source is None:
        raise SplitRefused(_NEEDS_A_FILE)
    now = defaults.now or datetime.now(timezone.utc)
    start = context.logical_start_time
    if start is None and not has_daily(parts_of(context).scenario_steps):
        start = now
    seed = context._checked_seed(None)
    if seed is None:
        seed = context._run_seed(None) if draws_seed else 0
    return Job(
        source=defaults.source,
        split=defaults.split,
        seed=seed,
        now=now,
        start=start,
        until=until,
        drain=defaults.drain if drain is None else drain,
        stats=stats,
        on_unhandled_failure=on_unhandled_failure,
        sync=sync,
        prepare=prepare,
    )


def run_script(context: SimulationContext, **settings: Any) -> None:
    """Runs a split model that a script made, for `SimulationContext.run`. Each run is a
    process that loads the script again, so the script has to define the model at its top
    level.

    Args:
        context: The model.
        **settings: As for `job_of`.

    Raises:
        SplitRefused: If the model is not in a file, or cannot be split as it says.
        SplitFailed: If a run fails.
    """
    # multiprocessing imports the script in each new process, before the run starts there
    if getattr(multiprocessing.current_process(), "_inheriting", False):
        raise SplitRefused(_NEEDS_A_FILE)
    name = getattr(sys.modules.get("__main__"), "__file__", None)
    if name is None or is_loading():
        raise SplitRefused(_NEEDS_A_FILE)
    file = Path(name).resolve()
    try:
        # Loaded once here too, so a mistake is found before any process starts
        loaded = load_context(file.parent, file.name)
    except NoContextError:
        raise SplitRefused(_NEEDS_A_FILE) from None
    if loaded.sim_id != context.sim_id:
        raise SplitRefused(
            f"app.split: {file.name} defines the model '{loaded.sim_id}' at its top "
            f"level, and app.run() runs '{context.sim_id}'. {_NEEDS_A_FILE}"
        )
    parts_of(context).defaults.source = parts_of(loaded).defaults.source
    run_job(job_of(context, **settings), parts_of(context).defaults.before_run)


def run_job(job: Job, before: List[Callable[[], Any]]) -> List[RunEnd]:
    """Does all runs of a job, each in a process of its own, and waits for them.

    Args:
        job: What to run.
        before: The functions that prepare the sinks, called once.

    Returns:
        List[RunEnd]: What each run gave, in the order of the runs.

    Raises:
        SplitFailed: If a run fails. The others are stopped, and close their sinks.
        KeyboardInterrupt: If the user stops the job. All runs close their sinks.
    """
    for setup in before:
        setup()
    runs = _Runs(job)
    try:
        runs.start()
        failure = runs.go_on()
    except BaseException:
        runs.stop()
        raise
    if failure is None:
        runs.join()
        return [end for _, end in sorted(runs.ends.items())]
    if failure.trace is not None:
        logger.error(failure.trace.rstrip())
    logger.info("A run has failed, so the other runs are stopped.")
    runs.stop()
    raise SplitFailed(f"{failure.message}. The other runs were stopped")


class _Runs:
    """The processes of a job, as the main process sees them.

    Attributes:
        ends: What each run gave that has ended well.
    """

    def __init__(self, job: Job):
        self.ends: Dict[int, RunEnd] = {}
        self._job = job
        self._processes: List[Any] = []
        self._data: List[Any] = []
        self._control: List[Any] = []
        # The runs whose changes the window needs, and those that have sent them
        self._in_step: List[int] = []
        self._came: Dict[int, Swap] = {}
        # Whether one of them wants a full garbage collection, which all then do
        self._collects = False

    def start(self) -> None:
        """Starts a process for each run."""
        # A forked process would hold copies of the pipes of the others, and nobody
        # would then see that one has ended
        spawn = multiprocessing.get_context("spawn")
        for index in range(self._job.split.runs):
            ours, theirs = spawn.Pipe()
            hears, says = spawn.Pipe(duplex=False)
            process = spawn.Process(
                target=run_part,
                args=(self._job, index, theirs, hears),
                name=f"desflow {self._job.name(index)}",
            )
            # Kept before it starts, because a Ctrl+C is raised right after the start
            self._data.append(ours)
            self._control.append(says)
            self._processes.append(process)
            try:
                start_process(process)
            finally:
                theirs.close()
                hears.close()
            self._in_step.append(index)

    def go_on(self) -> Optional[Failure]:
        """Passes the changes on, window by window, until all runs have ended.

        Returns:
            Optional[Failure]: The first failure, or None.
        """
        waiting = {self._data[index]: index for index in self._in_step}
        said = time.monotonic()
        while waiting:
            # The end of the process as well as that of its pipe: on Windows the main
            # process holds the run's end of the pipe until the run has taken it over, so
            # a run that dies before that would never close it
            ended = {
                self._processes[i].sentinel: self._data[i] for i in waiting.values()
            }
            ready = wait([*waiting, *ended], timeout=_LONG_WAIT)
            for pipe in [each for each in ready if each in waiting]:
                index = waiting[pipe]  # type: ignore[index]
                try:
                    kind, content = pickle.loads(pipe.recv_bytes())  # type: ignore[union-attr]
                except (EOFError, OSError):
                    return self._gone(index)
                if kind == FAILED:
                    return content
                if kind == ENDED:
                    self.ends[index] = content
                    del waiting[pipe]  # type: ignore[arg-type]
                else:
                    self._came[index], due = content
                    self._collects = self._collects or due
            for sentinel, pipe in ended.items():
                if sentinel in ready and pipe in waiting and not _has_data(pipe):
                    return self._gone(waiting[pipe])
            if self._in_step and len(self._came) == len(self._in_step):
                self._pass_on()
                said = time.monotonic()
            elif self._came and time.monotonic() - said >= _LONG_WAIT:
                said = time.monotonic()
                late = [i + 1 for i in self._in_step if i not in self._came]
                logger.info(
                    f"The other runs wait for run {', '.join(map(str, late))} of "
                    f"{self._job.split.runs}, which is still in the same window."
                )
        return None

    def _pass_on(self) -> None:
        """Sends the changes of all runs to each of them."""
        taken: Taken = [(i, swap.changes) for i, swap in sorted(self._came.items())]
        data = pickle.dumps((taken, self._collects), pickle.HIGHEST_PROTOCOL)
        self._collects = False
        for index in self._came:
            _send(self._data[index], data)
        self._in_step = [i for i in self._in_step if not self._came[i].leaves]
        self._came = {}

    def _gone(self, index: int) -> Failure:
        """The failure of a run that ended and said nothing."""
        process = self._processes[index]
        process.join(STOP_WAIT)
        return Failure(
            f"{self._job.name(index)} ended without a word, with exit code "
            f"{process.exitcode}"
        )

    def stop(self) -> None:
        """Ends all runs, which close their sinks first. A run that takes too long is
        killed, and so are all when the user presses Ctrl+C again."""
        try:
            for says, data in zip(self._control, self._data):
                _send(says, b"stop")
                # An empty answer also ends a wait for the others, which no signal
                # interrupts on Windows
                _send(data, b"")
            self.join()
        except KeyboardInterrupt:
            self._kill()
            raise

    def join(self) -> None:
        """Waits for the processes, and kills those that take too long."""
        until = time.monotonic() + STOP_WAIT
        open_pipes = list(self._data)
        while any(process.is_alive() for process in self._processes):
            if time.monotonic() >= until:
                self._kill()
                break
            # What they still send is read, because a run waits until it is
            open_pipes = [pipe for pipe in open_pipes if _drained(pipe)]
            time.sleep(0.02)
        for process in self._processes:
            if process.pid is not None:
                process.join()
        for pipe in (*self._data, *self._control):
            pipe.close()

    def _kill(self) -> None:
        for index, process in enumerate(self._processes):
            if process.is_alive():
                logger.warning(
                    f"{self._job.name(index)} did not stop, so it was killed. Records "
                    f"it had not written are lost."
                )
                process.kill()
                process.join()


def start_process(process: Any) -> None:
    """Starts a process that a Ctrl+C cannot end before it can close its sinks: it takes
    the signal over once it runs, and unblocks it then. Here a Ctrl+C is raised right
    after the start, not in the middle of it.

    Args:
        process: The process, as `multiprocessing` makes it.
    """
    if sys.platform == "win32":
        process.start()
        return
    came: List[Any] = []
    # The mask holds for this thread only, and any other, such as one of NumPy, can take
    # the signal. Python then calls the handler here, so that one waits as well
    handler = signal.getsignal(signal.SIGINT)
    waits = callable(handler) and threading.current_thread() is threading.main_thread()
    if waits:
        signal.signal(signal.SIGINT, lambda *given: came.append(given))
    before = signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGINT])
    try:
        process.start()
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, before)
        if waits:
            signal.signal(signal.SIGINT, handler)
    if came and callable(handler):
        handler(*came[0])


def _send(pipe: Any, data: bytes) -> None:
    """Sends to a run, which may have ended meanwhile. The next read finds that."""
    try:
        pipe.send_bytes(data)
    except OSError:
        pass


def _has_data(pipe: Any) -> bool:
    """Whether a message, or the end of the pipe, waits to be read."""
    try:
        return pipe.poll()
    except OSError:
        return True  # reading it gives the error


def _drained(pipe: Any) -> bool:
    """Reads what waits in a pipe, and says whether more can come."""
    try:
        while pipe.poll():
            pipe.recv_bytes()
    except (EOFError, OSError):
        return False
    return True
