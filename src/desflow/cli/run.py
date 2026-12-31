"""`desflow run`: runs a simulation file, or replications of it."""

import contextlib
import dataclasses
import functools
import logging
import multiprocessing
import os
import re
import secrets
import shlex
import signal
import sys
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, ContextManager, Dict, Iterator, List, Optional

import typer

from desflow.cli._common import (
    WORKER_ENDED,
    LOG_DATEFMT,
    LOG_FORMAT,
    fail,
    parse_until,
    parse_variables,
    quiet_builds,
    refuse,
    setup_logging,
)

logger = logging.getLogger("desflow.cli")


# The examples --help prints after the options, as odctl's help does
_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Run a blueprint, sending its records to its sinks[/dim]\n
  $ [bold cyan]desflow run shop.yaml[/bold cyan]\n\n
  [dim]# Print the first five events, with no services[/dim]\n
  $ [bold cyan]desflow run shop.yaml --sample 5[/bold cyan]\n\n
  [dim]# Print every record as a JSON line instead of sending it[/dim]\n
  $ [bold cyan]desflow run shop.yaml --stdout[/bold cyan]\n\n
  [dim]# Run 20 replications and print the mean and interval of each statistic[/dim]\n
  $ [bold cyan]desflow run shop.yaml --replications 20 --seed 7[/bold cyan]\n\n
  [dim]# Write the statistics of the run to a JSON file[/dim]\n
  $ [bold cyan]desflow run shop.yaml --summary result.json[/bold cyan]\n\n
  [dim]# Print the first five events again whenever the file changes[/dim]\n
  $ [bold cyan]desflow run shop.yaml --sample 5 --watch[/bold cyan]
"""


def register(app: typer.Typer) -> None:
    """Adds the `run` command to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("run", rich_help_panel="Run and Check", epilog=_EPILOG)(_run)


_RECORDS = "desflow.connectors.egress.local"


class _RecordFormatter(logging.Formatter):
    """Prints a Console sink's records as they are, and every other line with the format.

    The sink logs a batch of records in one call, so the format's time, level and name
    would start only the first record of each batch.
    """

    def format(self, record: logging.LogRecord) -> str:
        """The record's message alone for the Console sink, else the formatted line.

        Args:
            record: The log record.

        Returns:
            str: The line to print.
        """
        if record.name == _RECORDS:
            return record.getMessage()
        return super().format(record)


_BUILD_LOGGERS = ("desflow.builder", "desflow.core")


class _BelowDesflowLevel(logging.Filter):
    """Drops a record of the build or the environment below the level of the
    `desflow` logger, for `--replications`.

    Those runs set `desflow.builder` and `desflow.core` to WARNING before the file
    is read, and a child's own level decides for its records, so the level that
    `simulation.log_level` gives the `desflow` logger during the first build would
    not hide that build's warnings. A handler filter is applied when the record is
    written, after the file's level is set."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Whether the record is written.

        Args:
            record: The log record.

        Returns:
            bool: False for a record of a build logger below the `desflow` level.
        """
        if any(
            record.name == n or record.name.startswith(n + ".") for n in _BUILD_LOGGERS
        ):
            return record.levelno >= logging.getLogger("desflow").getEffectiveLevel()
        return True


@dataclass(frozen=True)
class _RunOptions:
    """What `desflow run` was given besides the file. A `--watch` child process gets
    it, so it is a plain dataclass that can be sent to another process."""

    until: Optional[str] = None
    seed: Optional[int] = None
    drain: bool = False
    replications: Optional[int] = None
    level: float = 0.95
    measure: Optional[List[str]] = None
    workers: int = 1
    sample: Optional[int] = None
    stdout: bool = False
    variables: Dict[str, str] = field(default_factory=dict)
    summary: Optional[str] = None
    log_level: Optional[str] = None
    precision: Optional[float] = None
    max_replications: int = 100
    split: Optional[int] = None
    window: Optional[str] = None
    part: Optional[int] = None
    # Left out of what is printed, because the address can hold a password
    store: Optional[str] = field(default=None, repr=False)
    job: Optional[str] = None


_SECRET_NAME = re.compile(
    r"passw|passphrase|pass(?![a-z])|pwd|secret|token|credential|dsn|(api|access|private)_?key",
    re.I,
)
_LOGIN_IN_URL = re.compile(r"(://[^/@\s:]*:)[^/@\s]+@")


def _shown(name: str, value: str) -> str:
    """The value of a `--var` as the log and the summary show it: `***` when its name
    says that it is a secret, and without the password of a URL. Both are kept longer
    than the run, and by more programs."""
    if _SECRET_NAME.search(name):
        return "***"
    return _LOGIN_IN_URL.sub(r"\1***@", value)


def _run_options(options: _RunOptions) -> str:
    """The options given that change the run, as a repeat command needs them."""
    text = f" --until {shlex.quote(options.until)}" if options.until is not None else ""
    text += " --drain" if options.drain else ""
    text += f" --split {options.split}" if options.split is not None else ""
    text += f" --window {shlex.quote(options.window)}" if options.window else ""
    if options.part:
        # Not the address of the store, because it can hold a password
        text += (
            f' --part {options.part} --job {options.job} --store "$DESFLOW_SPLIT_STORE"'
        )
    for name, value in options.variables.items():
        text += f" --var {shlex.quote(f'{name}={_shown(name, value)}')}"
    return text


# Each command is private: typer shows its docstring as the help text, so it
# carries no Args section, and register() gives the command its name
def _run(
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
    until: Annotated[
        Optional[str],
        typer.Option(
            metavar="TIME",
            help="Simulation time to stop at, in seconds or as a duration such as "
            "'10 min'. Overrides run.until in the file.",
        ),
    ] = None,
    seed: Annotated[
        Optional[int],
        typer.Option(
            metavar="N",
            help="The random seed. Overrides simulation.random_seed in the file. A "
            "run without one logs the seed it drew, with the command that repeats it.",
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
    replications: Annotated[
        Optional[int],
        typer.Option(
            metavar="N",
            min=2,
            help="Run N replications unpaced, with seeds spawned from the seed, and "
            "print the mean and confidence interval of each statistic.",
        ),
    ] = None,
    level: Annotated[
        float,
        typer.Option(
            help="The confidence level of the replications' intervals, between 0 "
            "and 1.",
        ),
    ] = 0.95,
    measure: Annotated[
        Optional[List[str]],
        typer.Option(
            metavar="NAME",
            help="A statistic to summarise, such as tasks.pack.wait_mean; repeat it "
            "for more. Defaults to every statistic the run publishes, at least up to typical.",
        ),
    ] = None,
    workers: Annotated[
        int,
        typer.Option(
            metavar="N",
            min=1,
            help="Replications run at once, each in its own process.",
        ),
    ] = 1,
    precision: Annotated[
        Optional[float],
        typer.Option(
            metavar="SHARE",
            help="Add replications to the first N, which are then 10 or more, until the "
            "half-width of every --measure is at most this share of its mean, such as "
            "0.05 for 5%.",
        ),
    ] = None,
    max_replications: Annotated[
        int,
        typer.Option(metavar="N", help="The most replications --precision runs."),
    ] = 100,
    split: Annotated[
        Optional[int],
        typer.Option(
            metavar="N",
            min=1,
            help="Run the model as N runs that go on in step, each in its own process "
            "with its share of the arrivals. Overrides run.split.runs in the file; 1 "
            "runs the model as one.",
        ),
    ] = None,
    window: Annotated[
        Optional[str],
        typer.Option(
            metavar="TIME",
            help="With a split, the simulated time after which each run sees the "
            "changes of the others, in seconds or as a duration such as '1 hour'. "
            "Overrides run.split.window in the file.",
        ),
    ] = None,
    part: Annotated[
        Optional[int],
        typer.Option(
            metavar="I",
            min=1,
            help="Do only run I of the split, from 1, in this process, while other "
            "computers do the others with the same command. Needs --store and --job.",
        ),
    ] = None,
    store: Annotated[
        Optional[str],
        typer.Option(
            metavar="URL",
            help="With --part, the Redis server through which the runs swap their "
            "changes, such as redis://host:6379. Set DESFLOW_SPLIT_STORE instead when "
            "it holds a password, because others can see a command line.",
        ),
    ] = None,
    job: Annotated[
        Optional[str],
        typer.Option(
            metavar="NAME",
            help="With --part, the name of the job, which is the same for all its parts "
            "and for no other job in the store.",
        ),
    ] = None,
    sample: Annotated[
        Optional[int],
        typer.Option(
            metavar="N",
            min=1,
            help="Print the first N events as JSON lines, unpaced, with no ingress "
            "and no real sinks.",
        ),
    ] = None,
    stdout: Annotated[
        bool,
        typer.Option(
            "--stdout",
            help="Print every record except the system.simulation.lag_seconds "
            "readings as a JSON line, instead of writing to the file's sinks. The "
            "lag readings describe the wall clock, not the model.",
        ),
    ] = False,
    summary: Annotated[
        Optional[str],
        typer.Option(
            metavar="PATH",
            help="When the run ends, write its statistics to PATH as one JSON file, or "
            "with --replications the summary and every replication's values. A single "
            "run then keeps its statistics at the typical level or above, so a model "
            "with sinks also sends them its statistics telemetry. A file already at "
            "PATH is removed when the run starts, and a run that fails or is stopped "
            "writes none. A run whose sinks lost records writes it and exits with 1.",
        ),
    ] = None,
    var: Annotated[
        Optional[List[str]],
        typer.Option(
            "--var",
            metavar="NAME=VALUE",
            help="Fill ${NAME} in the file and in the files it includes, before the "
            "environment does. A Python file reads it with os.environ. Repeat it for "
            "more.",
        ),
    ] = None,
    watch: Annotated[
        bool,
        typer.Option(
            "--watch",
            help="Run in a child process, and run again whenever the file or a .py "
            "file beside it changes. Needs the watch extra.",
        ),
    ] = False,
    log_level: Annotated[
        Optional[str],
        typer.Option(
            metavar="LEVEL",
            help="How much desflow logs: debug, info, warning or error. Overrides "
            "simulation.log_level in the file. Defaults to info.",
        ),
    ] = None,
) -> None:
    """Build the simulation in FILE and run it, or run replications of it.

    FILE is a YAML blueprint, or a Python file with a module-level
    `SimulationContext` or `LowLevelModel`. A Python file is imported, so its
    `if __name__ == "__main__":` block does not run; give the end with --until.
    """
    from desflow.config import LOG_LEVELS

    parse_until(until, ends=replications is not None)
    if log_level is not None and log_level not in LOG_LEVELS:
        refuse(f"--log-level is one of {', '.join(LOG_LEVELS)}, got {log_level!r}")
    options = _RunOptions(
        until,
        seed,
        drain,
        replications,
        level,
        measure,
        workers,
        sample,
        stdout,
        parse_variables(var),
        summary,
        log_level,
        precision,
        max_replications,
        split,
        window,
        part,
        store or (os.environ.get("DESFLOW_SPLIT_STORE") if part else None),
        job,
    )
    _check_part(options, one_run=sample is None and not (stdout or watch))
    for name, also, what in (
        ("--replications", replications is not None, "runs the model many times"),
        ("--watch", watch, "runs the model again after each change"),
    ):
        if split is not None and also:
            refuse(f"--split runs one job in parts; {name} {what}. Use one of them")
    if (sample is not None or stdout) and replications is not None:
        refuse("--sample and --stdout print one run; leave out --replications")
    if summary is not None and (sample is not None or watch):
        refuse(
            "--summary writes the statistics of one finished run; leave out --sample "
            "and --watch"
        )
    # The source's name, because typer 0.28 carries its own copy of click's enum
    given = [
        f"--{name.replace('_', '-')}"
        for name in ("measure", "level", "workers", "precision", "max_replications")
        if getattr(ctx.get_parameter_source(name), "name", "") == "COMMANDLINE"
    ]
    if given and replications is None:
        refuse(f"{', '.join(given)} can only be used with --replications; add it")
    if "--max-replications" in given and precision is None:
        refuse("--max-replications can only be used with --precision; add it")
    if watch:
        _watch(file, options)
    else:
        with _sigterm_as_interrupt():
            _run_once(str(file), options)


_JOB_NAME = re.compile(r"[A-Za-z0-9_.-]+")


def _check_part(options: _RunOptions, one_run: bool) -> None:
    """Refuses `--part`, `--store` and `--job` that do not come together."""
    if options.part is None:
        if options.job is not None or options.store is not None:
            refuse("--store and --job belong to --part; --part needs --store and --job")
        return
    if not options.store or options.job is None:
        refuse("--part needs --store and --job")
    if not _JOB_NAME.fullmatch(options.job):
        refuse(
            f"--job is letters, digits, '.', '_' and '-', such as january, got "
            f"{options.job!r}"
        )
    if not one_run or options.replications is not None:
        refuse(
            "--part does one run of a split; leave out --sample, --stdout, --watch and "
            "--replications"
        )


@contextlib.contextmanager
def _sigterm_as_interrupt() -> Iterator[None]:
    """Handles SIGTERM as Ctrl+C while the run lasts: it raises KeyboardInterrupt, so
    the run tears down, its sinks flush, and it ends with the same message.

    Airflow stops a task with SIGTERM, which would otherwise end the process at once.
    Only the main thread can set a handler, so a run started in another thread keeps
    the handler it has.
    """
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _run_once(path: str, options: _RunOptions) -> None:
    """Builds the model and runs it once, or runs its replications.

    A `--watch` child runs this for each pass. A failure exits with `fail` or
    `refuse`, which raise `typer.Exit`. `--log-level` holds the `desflow` logger at
    its level for the whole call, so every build keeps it whatever
    `simulation.log_level` says.

    Args:
        path: The model file.
        options: What `desflow run` was given besides the file.
    """
    from desflow.blueprint.build import hold_log_level
    from desflow.config import LOG_LEVELS

    held: ContextManager[None] = (
        hold_log_level(LOG_LEVELS[options.log_level])
        if options.log_level is not None
        else contextlib.nullcontext()
    )
    with held:
        _run_logged(path, options)


def _run_logged(path: str, options: _RunOptions) -> None:
    """`_run_once` once the level of the `desflow` logger is settled."""
    from desflow.analysis.runner import level_for
    from desflow.blueprint.build import Preview
    from desflow.blueprint.loader import BlueprintError
    from desflow.builder.context import parts_of
    from desflow.cli.check import error_place, raised_in
    from desflow.core.sinks import lost_text
    from desflow.loading import is_builder_file, load_context

    file = Path(path)
    until, seed, drain = options.until, options.seed, options.drain
    replications, sample = options.replications, options.sample
    stop_at = parse_until(until, ends=replications is not None)
    preview = Preview(sample) if sample is not None or options.stdout else None
    if options.summary is not None:
        _remove_earlier_summary(Path(options.summary), file)

    root = logging.getLogger()
    before = list(root.handlers)
    setup_logging(logging.INFO)
    # Only the handler basicConfig added, so a handler set up by the caller is kept
    for handler in root.handlers:
        if handler not in before:
            handler.setFormatter(_RecordFormatter(LOG_FORMAT, LOG_DATEFMT))
            if replications is not None:
                handler.addFilter(_BelowDesflowLevel())
    if replications is not None:
        # Each replication would log its build and teardown; the sinks still log
        for name in _BUILD_LOGGERS:
            logging.getLogger(name).setLevel(logging.WARNING)

    try:
        context = load_context(file.parent, file.name, preview, options.variables)
    except BlueprintError as exc:
        fail(str(exc))
    except (Exception, SystemExit) as exc:
        if not is_builder_file(file):
            raise
        # A Python file runs code of its own, so any error or exit is the file's
        fail(error_place(file, exc))
    quiet = logging.getLogger("desflow").getEffectiveLevel() >= logging.ERROR
    if replications is not None and quiet:
        # A level of error, from --log-level or the file, hides their warnings too,
        # also where a handler set up before the command has no _BelowDesflowLevel
        for name in _BUILD_LOGGERS:
            logging.getLogger(name).setLevel(logging.ERROR)

    if seed is not None:
        context.random_seed = seed
    defaults = parts_of(context).defaults
    # The run's seed is filled in later, so braces in the path and the until are doubled
    shown, repeat = (
        text.replace("{", "{{").replace("}", "}}")
        for text in (shlex.quote(path), _run_options(options))
    )
    defaults.repeat_hint = (
        f"Repeat it with: desflow run {shown} --seed {{seed}}{repeat}"
    )
    _set_split(context, options)
    if replications is not None:
        with quiet_builds():
            _replicate(file, replications, context, stop_at, options)
        return
    if _is_split(context, preview):
        _run_split(file, context, stop_at, options)
        return
    if options.part is not None:
        refuse("--part needs --split with more than 1 run, or run.split in the file")
    stats = level_for(None) if options.summary is not None else None
    no_events = stopped = False
    try:
        context.start(until=stop_at, drain=True if drain else None, stats=stats)
    except ValueError as exc:
        # A run value refused before the run starts, such as --drain without an
        # until, is reported as a blueprint error is; an error inside the run keeps
        # its traceback
        fail(str(exc))
    except Exception as exc:
        # A low-level model's function runs at the start, so its error is the file's,
        # as `desflow check` reports it
        if not is_builder_file(file) or not raised_in(file, exc):
            raise
        fail(error_place(file, exc))
    except KeyboardInterrupt:
        # Stopped while the model starts: start() has already stopped the
        # connectors, so the run ends as one stopped later does
        logger.info("Simulation stopped by user.")
        stopped = True
    started = not stopped
    try:
        if started:
            context.finish()
    except KeyboardInterrupt:
        logger.info("Simulation stopped by user.")
        stopped = True
    except RuntimeError as exc:
        # SimPy's message when the schedule empties before the run's end event; a
        # sample of a model that runs out of events ends there, as at `until`
        if sample is None or not str(exc).startswith(_EMPTY_SCHEDULE):
            raise
        no_events = True
    if sample is not None and parts_of(context).run.sample_seen < sample:
        _report_short_sample(context, sample, no_events)
    if options.summary is not None:
        _summarise_run(file, context, stop_at, options, stopped)
    lost = context.env.lost_records if started else {}
    if lost:
        # The run itself went well, so a summary is written first. A job that reads
        # the exit code must not take missing records for a success
        fail(lost_text(lost))


def _set_split(context: Any, options: _RunOptions) -> None:
    """Puts `--split` and `--window` in place of what the file says."""
    from desflow.builder.context import parts_of
    from desflow.models.split import Split

    if options.split is None and options.window is None:
        return
    defaults = parts_of(context).defaults
    before = defaults.split
    if before is None and options.split is None:
        refuse("--window needs --split, or run.split in the file")
    before = before or Split(1)
    window: Any = options.window
    if window is not None:
        with contextlib.suppress(ValueError):
            window = float(window)
    try:
        defaults.split = dataclasses.replace(
            before,
            runs=before.runs if options.split is None else options.split,
            window=before.window if window is None else window,
        )
    except ValueError as exc:
        refuse(str(exc))
    if defaults.split.runs > 1 and parts_of(context).low_level is not None:
        if not defaults.factor_is_given:
            context.factor = 0.0


def _is_split(context: Any, preview: Any) -> bool:
    """Whether the run is done by several processes. A preview runs the model as one."""
    from desflow.builder.context import parts_of

    split = parts_of(context).defaults.split
    if split is None or split.runs == 1:
        return False
    if preview is not None:
        logger.info("The model is split, and --sample and --stdout run it as one.")
        return False
    return True


@contextlib.contextmanager
def _log_of_run(level: Optional[str], index: int) -> Iterator[None]:
    """Sets up the log of one run of a split, as the command sets up its own. Each line
    names the run. The warnings of the build are left out, because the command has read
    the same file and logged them."""
    from desflow.blueprint.build import hold_log_level
    from desflow.config import LOG_LEVELS

    setup_logging(logging.INFO)
    line = LOG_FORMAT.replace("%(name)s", f"run {index + 1}: %(name)s")
    for handler in logging.getLogger().handlers:
        handler.setFormatter(_RecordFormatter(line, LOG_DATEFMT))
    held: ContextManager[None] = (
        contextlib.nullcontext() if level is None else hold_log_level(LOG_LEVELS[level])
    )
    with held, quiet_builds():
        yield


def _run_split(
    file: Path, context: Any, until: Optional[float], options: _RunOptions
) -> None:
    """Runs the model in several processes. The exit codes are those of one run."""
    from desflow.analysis.runner import level_for
    from desflow.builder.context import parts_of
    from desflow.core.sinks import lost_text
    from desflow.split.job import SplitFailed, job_of, run_job

    defaults = parts_of(context).defaults
    before, split = defaults.before_run, defaults.split
    assert split is not None  # _is_split() found it
    if options.part is not None and options.part > split.runs:
        refuse(
            f"--part {options.part} is not one of the {split.runs} runs of the split"
        )
    try:
        job = job_of(
            context,
            until,
            drain=True if options.drain else None,
            stats=level_for(None) if options.summary is not None else None,
            prepare=functools.partial(_log_of_run, options.log_level),
            draws_seed=options.part in (None, 1),
        )
    except ValueError as exc:
        fail(str(exc))
    try:
        if options.part is None:
            ends = run_job(job, before)
        else:
            job, end = _run_part(job, context.random_seed, before, options)
            ends = [end]
    except SplitFailed as exc:
        fail(str(exc))
    except KeyboardInterrupt:
        logger.info("Simulation stopped by user.")
        _say_no_summary(options)
        return
    if options.summary is not None:
        _summarise_split(file, context, job, ends, until, options)
    lost: Dict[str, int] = {}
    for end in ends:
        for sink, count in end.lost.items():
            lost[sink] = lost.get(sink, 0) + count
    if lost:
        fail(lost_text(lost))


def _run_part(job: Any, seed: Optional[int], before: Any, options: _RunOptions) -> Any:
    """Does one run of a split in this process, with the others on other computers."""
    try:
        from desflow.split.store import StoreError, run_in_store
    except ImportError:
        fail('--store needs redis. Install it with pip install "desflow[redis]"')
    index = (options.part or 1) - 1
    try:
        return run_in_store(
            job, index, str(options.store), str(options.job), seed, before
        )
    except StoreError as exc:
        fail(str(exc))


def _summarise_split(
    file: Path,
    context: Any,
    job: Any,
    ends: List[Any],
    until: Optional[float],
    options: _RunOptions,
) -> None:
    """Writes the summary of the runs of a split."""
    from desflow.analysis.runner import split_summary

    settings = _summary_settings(context, until, options)
    settings["seed"] = job.seed
    settings["split"] = dataclasses.asdict(job.split)
    if options.part is not None:
        settings["split"]["part"] = options.part
    results = [end.result for end in ends]
    document = split_summary(file, settings, results, first=options.part or 1)
    _write_summary(str(options.summary), document)


def _say_no_summary(options: _RunOptions) -> None:
    """Says on stderr that a stopped run wrote no summary, when one was asked for."""
    if options.summary is not None:
        typer.echo(
            f"The run was stopped, so no summary was written to {options.summary}.",
            err=True,
        )


def _summarise_run(
    file: Path,
    context: Any,
    until: Optional[float],
    options: _RunOptions,
    stopped: bool,
) -> None:
    """Writes the summary of a single run that has ended; a stopped run writes none,
    and stderr says so."""
    from desflow.analysis.models import RunResult
    from desflow.analysis.runner import run_summary

    path = str(options.summary)
    if stopped:
        _say_no_summary(options)
        return
    measured = RunResult(
        readings=context.env.stats.readings(),
        streams=context.sampler.streams,
        sim_id=context.sim_id,
        ended_at=context.env.now,
    )
    settings = _summary_settings(context, until, options)
    settings["seed"] = context.sampler.seed
    _write_summary(path, run_summary(file, settings, measured, context.env.now))


def _remove_earlier_summary(path: Path, file: Path) -> None:
    """Removes a summary an earlier run left at `path`, so it cannot be read as this
    run's; exits 2 when `path` is the blueprint `file` itself, and 1 when `path` is a
    folder or cannot be a file."""
    if path.exists() and file.exists() and os.path.samefile(path, file):
        refuse(f"--summary {path} is the file being run; give another path")
    if path.is_dir():
        fail(f"--summary {path} is a folder; give a file path")
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        fail(f"cannot write the summary to {path}: {exc}")


def _summary_settings(
    context: Any, until: Optional[float], options: _RunOptions
) -> Dict[str, Any]:
    """The settings a run summary records: the options given, else the file's."""
    from desflow.builder.context import parts_of

    defaults = parts_of(context).defaults
    replicated = options.replications is not None
    return {
        "until": until if until is not None else defaults.until,
        "drain": True if options.drain else defaults.drain or False,
        "seed": None,
        "replications": options.replications,
        "level": options.level if replicated else None,
        "measures": options.measure,
        "workers": options.workers if replicated else None,
        "variables": {k: _shown(k, v) for k, v in options.variables.items()},
    }


def _write_summary(path: str, document: Dict[str, Any]) -> None:
    """Writes the summary to `path`; a file that cannot be written exits 1."""
    from desflow.analysis.runner import write_run_summary

    try:
        write_run_summary(path, document)
    except OSError as exc:
        fail(f"cannot write the summary to {path}: {exc}")


# The start of the RuntimeError SimPy raises when no event is left before `until`
_EMPTY_SCHEDULE = "No scheduled events left"


def _report_short_sample(context: Any, sample: int, no_events: bool = False) -> None:
    """Says on stderr that the run ended before it printed `sample` events."""
    from desflow.builder.context import parts_of

    run = parts_of(context).run
    seen = run.sample_seen
    ended = run.until is not None and context.env.now >= run.until
    where = " at until" if ended else ""
    if no_events:
        where = " with no events left,"
    typer.echo(f"sample ended{where} with {seen} of {sample} events", err=True)


def _replicate(
    file: Path,
    n: int,
    context: Any,
    until: Optional[float],
    options: _RunOptions,
) -> None:
    """Runs the replications and prints their summary; `--drain` drains each.

    Args:
        file: The model file.
        n: How many replications.
        context: The context built from the file, which gives the seed and the
            `run.until` the replications take when none is given.
        until: The end time, or None for the file's `run.until`.
        options: What `desflow run` was given besides the file.
    """
    from concurrent.futures import BrokenExecutor

    from desflow.analysis.runner import replicate, run_summary
    from desflow.builder.context import parts_of
    from desflow.loading import load_context

    seed = context.random_seed
    if seed is None:
        seed = secrets.randbelow(2**32)
    model: Any = file
    if options.variables:
        # Each replication builds the file again, with the same variables
        model = functools.partial(
            load_context, file.parent, file.name, variables=options.variables
        )
        if until is None:
            until = parts_of(context).defaults.until
    try:
        result = replicate(
            model,
            n,
            seed=seed,
            until=until,
            measures=options.measure,
            level=options.level,
            workers=options.workers,
            drain=True if options.drain else None,
            precision=options.precision,
            max_n=options.max_replications,
        )
    except ValueError as exc:
        fail(str(exc))
    except BrokenExecutor:
        fail(f"{WORKER_ENDED}; give fewer --workers")
    except KeyboardInterrupt:
        # Ended as a single run is: the log line, and with --summary the line that no
        # summary was written
        logger.info("Simulation stopped by user.")
        _say_no_summary(options)
        return
    typer.echo(result.summary_text())
    typer.echo(f"\nSeed {seed}; replication seeds: {', '.join(map(str, result.seeds))}")
    typer.echo(
        f"Repeat one replication with: desflow run {shlex.quote(str(file))} "
        "--seed <its seed>"
        f"{_run_options(options)}"
    )
    if options.summary is not None:
        settings = _summary_settings(context, until, options)
        settings["seed"] = seed
        _write_summary(options.summary, run_summary(file, settings, result))


# How long a stopped run is given to flush its sinks: the default drain_stall_seconds
# of 30 plus 5
_STOP_WAIT = 35
_KILL_WAIT = 5


class _BlueprintFilter:
    """Which changes under the folder of the model start a new run: the file itself,
    and a `.py` file below its folder. Output a run writes beside the file, such as
    `data/events.parquet`, and the folders `watchfiles` ignores, such as `.venv` and
    `__pycache__`, start nothing.

    It is a `watchfiles` filter: called with a change and a path, it returns whether
    the change counts.

    Args:
        file: The model file.
    """

    def __init__(self, file: Path):
        from watchfiles import DefaultFilter

        self._default = DefaultFilter()
        self._file = file.resolve()
        self._folder = self._file.parent

    def __call__(self, change: Any, path: str) -> bool:
        from desflow.loading import is_builder_file

        if not self._default(change, path):
            return False
        changed = Path(path).resolve()
        return changed == self._file or (
            is_builder_file(changed) and self._folder in changed.parents
        )


def _child(path: str, options: _RunOptions) -> None:
    """The process target of a `--watch` pass: `_run_once`, whose errors it has
    already printed, and a Ctrl+C before the run starts as a quiet stop."""
    try:
        _run_once(path, options)
    except (typer.Exit, KeyboardInterrupt):
        pass


def _start(context: Any, file: Path, options: _RunOptions) -> Any:
    """Starts one pass of the file in a new process and returns the process."""
    child = context.Process(target=_child, args=(str(file), options))
    child.start()
    return child


def _stop(child: Any, interrupt: bool) -> None:
    """Waits for a pass to end, stopping it first when `interrupt` is true.

    A stop is SIGINT, which the run handles as Ctrl+C: it tears down and flushes its
    sinks. Native Windows has no such signal for another process, so the process is
    terminated there. A pass that has not ended after `_STOP_WAIT` seconds is killed,
    and stderr says its unwritten records are lost.

    Args:
        child: The process of the pass.
        interrupt: True to send the stop; False when Ctrl+C has already reached it.
    """
    if child.is_alive() and interrupt:
        if sys.platform == "win32":
            child.terminate()
        else:
            os.kill(child.pid, signal.SIGINT)
    child.join(_STOP_WAIT)
    if child.is_alive():
        typer.echo(
            f"The run did not stop in {_STOP_WAIT} seconds, so it was killed. Records "
            f"it had not written are lost.",
            err=True,
        )
        child.kill()
        child.join(_KILL_WAIT)


def _watch(file: Path, options: _RunOptions) -> None:
    """Runs the file in a child process, and again each time `_BlueprintFilter`
    accepts a change. Ctrl+C ends the watch with exit code 0 once the run has stopped.

    A new process for each pass starts from a fresh interpreter, so an edited `!python`
    module is imported again and a sink that is stuck cannot keep the next run alive.

    Args:
        file: The model file.
        options: What `desflow run` was given besides the file.
    """
    try:
        from watchfiles import watch
    except ImportError:
        fail('--watch needs watchfiles. Install it with pip install "desflow[watch]"')

    spawn = multiprocessing.get_context("spawn")
    child = _start(spawn, file, options)
    try:
        for changes in watch(
            file.parent, watch_filter=_BlueprintFilter(file), raise_interrupt=False
        ):
            names = ", ".join(sorted({Path(path).name for _, path in changes}))
            typer.echo(f"Changed: {names}. Running again.", err=True)
            _stop(child, interrupt=True)
            child = _start(spawn, file, options)
    except KeyboardInterrupt:
        # Ctrl+C while a pass is being stopped or started: the watch ends with 0
        pass
    finally:
        # Ctrl+C has already reached the child
        _stop(child, interrupt=False)
