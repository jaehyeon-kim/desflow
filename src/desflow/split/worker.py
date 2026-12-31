"""One run of a job: it loads the model, goes on window by window and closes its sinks."""

import contextlib
import functools
import sys
import traceback
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, ContextManager, Optional, Union

from desflow.analysis.models import RunResult, spawn_seeds
from desflow.blueprint.build import hold_now
from desflow.blueprint.loader import BlueprintError
from desflow.builder.context import SimulationContext, parts_of
from desflow.builder.division import Division
from desflow.builder.split_checks import SplitRefused
from desflow.builder.task import TaskFailed
from desflow.models.split import Split, set_part
from desflow.split.changes import Changes
from desflow.split.encoding import NotData
from desflow.split.link import Failure, JobStopped, Link, PipeLink, RunEnd
from desflow.split.windows import RuleMissing, windows

if TYPE_CHECKING:
    from desflow.models.settings import Drain

# The errors whose message says all, so it comes without the time and the traceback
_PLAIN = (BlueprintError, NotData, RuleMissing, SplitRefused)


@dataclass(frozen=True)
class Job:
    """What all runs of a job are given. It is sent to each process.

    Attributes:
        source: What builds the model: the path of a blueprint, or a function.
        split: How it is split.
        seed: The seed of the job.
        now: The moment that relative times in the model count from.
        start: The `logical_start_time` of each run, or None when the model needs one and
            has none, which each run then refuses.
        until: The end of the runs, or None for the one of the model.
        drain: Whether each run drains, or None for what the model says.
        stats: The lowest statistics level that the runs keep.
        on_unhandled_failure: As for `SimulationContext.run`.
        sync: As for `SimulationContext.run`.
        prepare: What sets up the log of a run, from its number, for the time it lasts.
    """

    source: Union[Path, Callable[[], SimulationContext]]
    split: Split
    seed: int
    now: datetime
    start: Optional[datetime] = None
    until: Any = None
    drain: Union[None, bool, "Drain", dict] = None
    stats: Optional[str] = None
    on_unhandled_failure: Optional[str] = None
    sync: Optional[bool] = None
    prepare: Optional[Callable[[int], ContextManager[Any]]] = None

    def name(self, index: int) -> str:
        """A run as the messages name it, such as `run 2 of 4`.

        Args:
            index: The number of the run, from 0.
        """
        return f"run {index + 1} of {self.split.runs}"

    def load(self, index: int) -> SimulationContext:
        """Builds the model of one run.

        Args:
            index: The number of the run, from 0.
        """
        source = self.source
        if isinstance(source, Path):
            source = functools.partial(SimulationContext.from_yaml, source)
        with hold_now(self.now):
            context = source()
        if self.start is not None:
            context.logical_start_time = self.start
        # A split is refused with another one. A low-level model names none
        context.factor = 0.0
        defaults = parts_of(context).defaults
        # The functions of `run.before` prepare a sink, which happens once for the job
        defaults.before_run = []
        defaults.split = self.split
        defaults.division = Division(
            index,
            self.split,
            self.seed,
            spawn_seeds(self.seed, self.split.runs)[index],
        )
        return context


def run_part(job: Job, index: int, data: Any, control: Any) -> None:
    """The process of one run, whose main process is on the same computer. It exits with
    1 when the run fails.

    Args:
        job: What to run.
        index: The number of the run, from 0.
        data: The run's end of the pipe for changes.
        control: The run's end of the pipe on which the main process ends the run.
    """
    link = PipeLink(data, control)
    try:
        link.end(run_one(job, index, link))
    except JobStopped:
        pass
    except BaseException:
        sys.exit(1)  # the main process has the failure


def run_one(job: Job, index: int, link: Link) -> RunEnd:
    """Does one run of a job in this process.

    Args:
        job: What to run.
        index: The number of the run, from 0.
        link: What reaches the other runs.

    Returns:
        RunEnd: What the run gives.

    Raises:
        JobStopped: If the job ended before the run did. Its sinks are closed.
        BaseException: The error of the run, once the others know of it and its sinks
            are closed.
    """
    set_part(index, job.split.runs)
    prepared = contextlib.nullcontext() if job.prepare is None else job.prepare(index)
    with prepared:
        context: Optional[SimulationContext] = None
        try:
            context = job.load(index)
            division = parts_of(context).defaults.division
            assert division is not None  # load() gave it
            changes = Changes(context, division)
            context.start(
                job.until,
                drain=job.drain,
                stats=job.stats,
                on_unhandled_failure=job.on_unhandled_failure,
                sync=job.sync,
            )
            _go_on(context, changes, job.split.window, link)
            link.closing()
            context.finish()
            assert context.sampler is not None  # the start made it
            measured = RunResult(
                readings=context.env.stats.readings(),
                streams=context.sampler.streams,
                sim_id=context.sim_id,
                ended_at=context.env.now,
            )
            return RunEnd(index, measured, context.env.lost_records)
        except BaseException as error:
            link.closing()
            if not isinstance(error, JobStopped):
                # Before the sinks are closed, which can take a while
                link.fail(_failure(job.name(index), context, error))
            if context is not None:
                context.close()
            raise


def _go_on(
    context: SimulationContext, changes: Changes, window: Any, link: Link
) -> None:
    """Runs a started run up to its end, and swaps its changes after each window."""
    state = parts_of(context).run
    # `stop` is refused in a split, so an end event is that of a drain
    drains = state.end is not None
    steps = windows(context, changes, window, state.until, drains)
    swap, number = next(steps), 1
    with contextlib.suppress(StopIteration):
        while True:
            swap = steps.send(link.swap(number, swap))
            number += 1


def _failure(
    name: str, context: Optional[SimulationContext], error: BaseException
) -> Failure:
    """What the others are told of the error of a run."""
    if isinstance(error, _PLAIN):
        return Failure(f"{name}: {error}")
    if isinstance(error, KeyboardInterrupt):
        return Failure(f"{name} was stopped from outside")
    text = str(error)
    if not isinstance(error, TaskFailed):
        text = f"{type(error).__name__}: {text}"
    trace = "".join(traceback.format_exception(error))
    if context is None or not context.started:
        return Failure(f"{name} failed while it started: {text}", trace)
    at = f"{context.env.now:g} s of simulated time"
    return Failure(f"{name} failed at {at}: {text}", trace)
