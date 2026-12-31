"""`desflow profile`: shows where the time of a run or of a split goes."""

import contextlib
import dataclasses
import functools
import logging
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Dict, Iterator, List, Optional

import typer

from desflow.cli._common import (
    fail,
    hold_warning,
    parse_until,
    parse_variables,
    quiet_builds,
    refuse,
    setup_logging,
)
from desflow.cli.run import _RunOptions, _set_split, _sigterm_as_interrupt

if TYPE_CHECKING:
    from desflow.builder.context import SimulationContext
    from desflow.split.worker import Job

# The examples --help prints after the options, as odctl's help does
_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Which part of desflow takes the time of a run?[/dim]\n
  $ [bold cyan]desflow profile shop.yaml --until '10 days'[/bold cyan]\n\n
  [dim]# Why is a split into 8 runs not 8 times as fast?[/dim]\n
  $ [bold cyan]desflow profile shop.yaml --split 8[/bold cyan]\n\n
  [dim]# Try a longer window[/dim]\n
  $ [bold cyan]desflow profile shop.yaml --split 8 --window '1 day'[/bold cyan]\n\n
  [dim]# Print the result as JSON[/dim]\n
  $ [bold cyan]desflow profile shop.yaml --json[/bold cyan]
"""

# The least work, in seconds, that a run or a share of a split needs, so that the time
# between two runs of the same work does not hide it
_LEAST_WORK = 0.2


def register(app: typer.Typer) -> None:
    """Adds the `profile` command to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("profile", rich_help_panel="Run and Check", epilog=_EPILOG)(_profile)


# Each command is private: typer shows its docstring as the help text, so it
# carries no Args section
def _profile(
    ctx: typer.Context,
    file: Annotated[
        Path,
        typer.Argument(
            help="The simulation: a YAML blueprint, or a builder or low-level Python file.",
            metavar="FILE",
            exists=True,
            dir_okay=False,
            readable=True,
        ),
    ],
    split: Annotated[
        Optional[int],
        typer.Option(
            metavar="N",
            min=2,
            help="Show what keeps a split into N runs from taking an Nth of the time of "
            "one run. FILE says what the runs share, as for desflow run --split.",
        ),
    ] = None,
    window: Annotated[
        Optional[str],
        typer.Option(
            metavar="TIME",
            help="With --split, the simulated time after which each run sees the "
            "changes of the others, in seconds or as a duration such as '1 hour'. "
            "Overrides run.split.window in the file.",
        ),
    ] = None,
    store: Annotated[
        Optional[str],
        typer.Option(
            metavar="URL",
            help="With --split, let the runs swap their changes through this Redis, as "
            "runs on several computers do.",
        ),
    ] = None,
    until: Annotated[
        Optional[str],
        typer.Option(
            metavar="TIME",
            help="Simulation time to stop at, in seconds or as a duration such as "
            "'10 days'. Overrides run.until in the file.",
        ),
    ] = None,
    drain: Annotated[
        bool,
        typer.Option(
            "--drain",
            help="At the end time, stop the arrivals and keep running until every "
            "entity in the model has left. Sets run.drain in the file to true.",
        ),
    ] = False,
    seed: Annotated[
        Optional[int],
        typer.Option(
            metavar="N",
            help="The random seed. Overrides simulation.random_seed in the file.",
        ),
    ] = None,
    var: Annotated[
        Optional[List[str]],
        typer.Option(
            "--var",
            metavar="NAME=VALUE",
            help="Fill ${NAME} in the file, before the environment does. A Python file "
            "reads it with os.environ. Repeat it for more.",
        ),
    ] = None,
    sinks: Annotated[
        bool,
        typer.Option(
            "--sinks",
            help="Measure the sinks of the model too, which then get the records. "
            "Without it the records are made and dropped.",
        ),
    ] = False,
    as_json: Annotated[
        bool,
        typer.Option(
            "--json",
            help="Print the result as JSON (schema_version 0, experimental).",
        ),
    ] = False,
) -> None:
    """Show where the time of a run of FILE goes.

    It runs the model several times, each time as fast as the computer can, so nothing
    else should use the computer meanwhile. Without --split it shows the share of each part
    of desflow in the time of one run. With --split it shows in seconds what comes on top
    of an Nth of the work.
    """
    from desflow.profile.cases import CaseFailed

    end = parse_until(until, ends=True)
    if window is not None and split is None:
        refuse("--window can only be used with --split; add it")
    if store is not None and split is None:
        refuse("--store can only be used with --split; add it")
    variables = parse_variables(var)
    setup_logging(logging.WARNING)
    hold_warning(ctx)
    context = _loaded(file, variables)
    if seed is not None:
        context.random_seed = seed
    _set_split(context, _RunOptions(split=split, window=window))
    try:
        job = _job(file, context, variables, split is not None, end, drain)
    except ValueError as exc:
        fail(str(exc))
    try:
        with _sigterm_as_interrupt():
            if split is None:
                found: Any = _measure_run(context.sim_id, job, sinks)
            else:
                found = _measure_split(context.sim_id, job, sinks, store)
    except CaseFailed as exc:
        fail(str(exc))
    except KeyboardInterrupt:
        typer.echo("Stopped, so there is nothing to show.", err=True)
        raise typer.Exit(code=1) from None
    typer.echo(found.json() if as_json else found.text())


def _loaded(file: Path, variables: Dict[str, str]) -> "SimulationContext":
    """Builds the model, and refuses one whose time says nothing about desflow."""
    from desflow.blueprint.loader import BlueprintError
    from desflow.builder.context import parts_of
    from desflow.cli.check import error_place
    from desflow.connectors.decisions.python import PythonDecisions
    from desflow.loading import is_builder_file, load_context

    try:
        context = load_context(file.parent, file.name, variables=variables)
    except BlueprintError as exc:
        fail(str(exc))
    except (Exception, SystemExit) as exc:
        if not is_builder_file(file):
            raise
        # A Python file runs code of its own, so any error or exit is the file's
        fail(error_place(file, exc))
    parts = parts_of(context)
    live = [f"arrival '{name}' starts an entity" for name in parts.arrivals.streams]
    live += [
        f"decision source '{name}' answers a task"
        for name, source in parts.sinks.decisions.items()
        if not isinstance(source, PythonDecisions)
    ]
    if live:
        fail(
            f"{live[0]} for a message from another program, so the time of the run is "
            f"that of the messages. Profile a model without a live source, such as one "
            f"that replays its arrivals from a file"
        )
    return context


def _job(
    file: Path,
    context: "SimulationContext",
    variables: Dict[str, str],
    splits: bool,
    until: Optional[float],
    drain: bool,
) -> "Job":
    """What all measured runs have in common, among them the seed, so all of them do the
    same work.

    Raises:
        ValueError: If the model cannot be split as it says.
    """
    from desflow.builder.context import parts_of
    from desflow.loading import load_context
    from desflow.models.split import Split
    from desflow.profile.cases import run_at_full_speed
    from desflow.split.job import job_of
    from desflow.split.worker import Job

    defaults = parts_of(context).defaults
    drains = True if drain else None
    if splits:
        job = job_of(context, until, drain=drains)
    else:
        if until is None and defaults.stop is None and not _ends(context):
            fail("the run needs an end: give --until, or set run.until in the file")
        if context.factor or context.go_live_at is not None:
            typer.echo(
                "The model follows the clock, whose waits would hide where the time "
                "goes. It is run as fast as the computer can.",
                err=True,
            )
            run_at_full_speed(context)
        seed = context._checked_seed(None)
        job = Job(
            source=Path(),  # given below
            split=Split(1),
            seed=context._run_seed(None) if seed is None else seed,
            now=defaults.now or datetime.now(timezone.utc),
            start=context.logical_start_time,
            until=until,
            drain=drains,
        )
    return dataclasses.replace(
        job,
        source=functools.partial(
            load_context, file.parent, file.name, variables=variables
        ),
        prepare=_quiet,
    )


def _ends(context: "SimulationContext") -> bool:
    """Whether the file gives its run an end."""
    from desflow.analysis.models import seconds
    from desflow.builder.context import parts_of

    defaults = parts_of(context).defaults
    if isinstance(defaults.segments, list):
        # An entry with neither an until nor a stop runs to the end of the run
        return all(
            each.get("until") is not None or each.get("stop") is not None
            for each in defaults.segments
        )
    end = seconds(defaults.until, "run.until")
    return end is not None and not math.isinf(end)


@contextlib.contextmanager
def _quiet(index: int) -> Iterator[None]:
    """Sets up the log of a measured process, which shows warnings and errors. Those of the
    build are left out, because the command has built the same model."""
    from desflow.blueprint.build import hold_log_level

    setup_logging(logging.WARNING)
    with hold_log_level(logging.WARNING), quiet_builds():
        yield


def _say(number: int, of: int, what: str) -> None:
    """Says on stderr which run goes on, because they take as long as the model does."""
    typer.echo(f"Measuring {number} of {of}: {what}", err=True)


def _check_length(work: float, runs: int) -> None:
    """Refuses a run that is too short to measure."""
    if work < _LEAST_WORK * runs:
        split = f" for a split into {runs}" if runs > 1 else ""
        fail(
            f"the simulation takes {work:.2f} s as one run, which is too short to "
            f"measure. It needs {_LEAST_WORK * runs:.1f} s or more{split}: give a later "
            f"--until"
        )


def _measure_run(sim_id: str, job: "Job", sinks: bool) -> Any:
    """Runs the model for its time and with Python's profiler, and once more with its
    sinks when they are asked for."""
    from desflow.profile.cases import ONE, measure
    from desflow.profile.report import run_profile

    of = 3 if sinks else 2
    _say(1, of, "the run")
    plain = measure(job, ONE)
    _check_length(plain.runs[0].work, 1)
    _say(2, of, "the run with Python's profiler, which is slower")
    profiled = measure(job, ONE, profiled=True)
    written = None
    if sinks and plain.runs[0].sinks:
        _say(3, of, "the run with its sinks, and each sink on its own")
        written = measure(job, ONE, sinks=True, each=True)
    return run_profile(sim_id, plain, profiled, written)


def _measure_split(sim_id: str, job: "Job", sinks: bool, store: Optional[str]) -> Any:
    """Runs the model as one, then each run of the split alone, then the split, and shows
    what the first run spends its time on."""
    from desflow.profile.cases import ONE, SHARE, SPLIT, measure
    from desflow.profile.report import run_profile, split_profile

    runs = job.split.runs
    of = runs + (5 if sinks else 4)
    _say(1, of, "the model as one run")
    one = measure(job, ONE, sinks=sinks)
    _check_length(one.runs[0].work, runs)
    shares = []
    for index in range(runs):
        _say(index + 2, of, f"run {index + 1} of the split, alone")
        shares.append(measure(job, SHARE, index, sinks=sinks))
    through = " through the store" if store else ""
    _say(runs + 2, of, f"the split, {runs} runs at once{through}")
    split = measure(job, SPLIT, sinks=sinks, store=store)
    name = job.name(0)
    _say(runs + 3, of, f"{name}, whose records are dropped")
    plain = measure(job, SHARE)
    _say(runs + 4, of, f"{name} with Python's profiler, which is slower")
    profiled = measure(job, SHARE, profiled=True)
    written = None
    if sinks and plain.runs[0].sinks:
        _say(runs + 5, of, f"{name} with its sinks, and each sink on its own")
        written = measure(job, SHARE, sinks=True, each=True)
    first = run_profile(f"{sim_id}, {name},", plain, profiled, written)
    window: Any = job.split.window
    return split_profile(
        sim_id, window, one, shares, split, sinks, first, store is not None
    )
