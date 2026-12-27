"""`desflow discover`: writes a blueprint from an event log."""

from dataclasses import dataclass
from datetime import tzinfo
from pathlib import Path
from typing import Any, TYPE_CHECKING, Annotated, Dict, List, Optional, Tuple

import typer

from desflow.cli import _logs
from desflow.cli._common import hold_warning, refuse

if TYPE_CHECKING:
    from desflow.mining import EventLog

# The examples --help prints after the options, as odctl's help does
_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Write discovered.yaml from a log, and print the report[/dim]\n
  $ [bold cyan]desflow discover orders.csv[/bold cyan]\n\n
  [dim]# Name the columns and the files[/dim]\n
  $ [bold cyan]desflow discover orders.csv --case order_id --out shop.yaml --report shop.md[/bold cyan]\n\n
  [dim]# Read an OCEL log, whose orders have items with activities of their own[/dim]\n
  $ [bold cyan]desflow discover orders.jsonocel --object order[/bold cyan]\n\n
  [dim]# Read a log in cloud storage, or the one that a YAML file describes[/dim]\n
  $ [bold cyan]desflow discover s3://shop/orders.parquet[/bold cyan]\n
  $ [bold cyan]desflow discover orders-table.yaml[/bold cyan]\n\n
  [dim]# Measure the numbers of a blueprint you wrote[/dim]\n
  $ [bold cyan]desflow discover orders.csv --blueprint draft.yaml --out shop.yaml[/bold cyan]\n\n
  [dim]# Choose the settings, and score the model on cases it has not seen[/dim]\n
  $ [bold cyan]desflow discover orders.csv --tune --workers 4[/bold cyan]
"""


def register(app: typer.Typer) -> None:
    """Adds the `discover` command to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("discover", rich_help_panel="Event Logs", epilog=_EPILOG)(_discover)


def _discover(
    ctx: typer.Context,
    log: _logs.LogFile,
    out: Annotated[
        Optional[Path],
        typer.Option(
            metavar="FILE",
            help="Write the blueprint here, discovered.yaml by default.",
            dir_okay=False,
        ),
    ] = None,
    report: Annotated[
        Optional[Path],
        typer.Option(
            metavar="FILE",
            help="Write the report here, as Markdown, rather than printing it.",
            dir_okay=False,
        ),
    ] = None,
    blueprint: Annotated[
        Optional[Path],
        typer.Option(
            metavar="FILE",
            help="Keep the tasks and routes of this blueprint, and measure its numbers "
            "on LOG. The file itself is not changed.",
            exists=True,
            dir_okay=False,
        ),
    ] = None,
    task: Annotated[
        Optional[List[str]],
        typer.Option(
            metavar="ACTIVITY=TASK",
            help="With --blueprint, the task of an activity that has another name. "
            "Repeat it for several.",
        ),
    ] = None,
    noise: Annotated[
        Optional[float],
        typer.Option(
            min=0,
            max=1,
            help="Leave out a step that follows another less often than this share of "
            "the most frequent one, where no order is found with it. 0.2 by default.",
        ),
    ] = None,
    overlap: Annotated[
        Optional[float],
        typer.Option(
            min=0,
            max=1,
            help="Two activities are parallel when their times overlap in more than "
            "this share of the cases of the rarer one. 0.1 by default.",
        ),
    ] = None,
    no_run: Annotated[
        bool,
        typer.Option(
            "--no-run",
            help="Do not run the blueprint to compare its records with LOG.",
        ),
    ] = False,
    no_payloads: Annotated[
        bool,
        typer.Option(
            "--no-payloads",
            help="Leave out the other columns of LOG, apart from the attributes that "
            "decide a route or who is served first.",
        ),
    ] = False,
    workers_differ: Annotated[
        bool,
        typer.Option(
            "--workers-differ",
            help="Give each worker of a pool a speed, hours and skills of its own, where "
            "they differ. LOG has to name who did each activity.",
        ),
    ] = False,
    open_at: Annotated[
        Optional[str],
        typer.Option(
            metavar="TIME",
            help="Start the blueprint at this time with the cases that are open then, "
            "such as 2026-03-02T09:00. The report gives the expected end of each.",
        ),
    ] = None,
    tune: Annotated[
        bool,
        typer.Option(
            "--tune",
            help="Try other settings, keep those whose runs are closer to LOG, and "
            "score the model on the last 20% of the cases. It needs 200 cases.",
        ),
    ] = False,
    runs: Annotated[
        Optional[int],
        typer.Option(
            min=1,
            help="With --tune, the most runs that choose the settings. 100 by default.",
        ),
    ] = None,
    workers: Annotated[
        Optional[int],
        typer.Option(
            min=1, help="With --tune, how many runs go on at once. 1 by default."
        ),
    ] = None,
    force: Annotated[
        bool, typer.Option("--force", help="Write over files that exist.")
    ] = False,
    case: _logs.CaseColumn = None,
    activity: _logs.ActivityColumn = None,
    start: _logs.StartColumn = None,
    end: _logs.EndColumn = None,
    enabled: _logs.EnabledColumn = None,
    resource: _logs.ResourceColumn = None,
    case_object: _logs.CaseObject = None,
    timezone: _logs.Timezone = "UTC",
) -> None:
    """Write a blueprint from LOG: its tasks, routes, service times, arrivals, resources, opening hours and the fields of its records."""
    from desflow.mining import Columns
    from desflow.mining.sources import file_name

    out = out or Path("discovered.yaml")
    if blueprint is None and task:
        refuse("--task needs --blueprint")
    if blueprint is not None and no_payloads:
        refuse(
            "--blueprint keeps the payloads of its file, so it takes no --no-payloads"
        )
    if blueprint is not None and (noise is not None or overlap is not None):
        refuse("--noise and --overlap find an order, and --blueprint gives one")
    if blueprint is not None and workers_differ:
        refuse(
            "--blueprint keeps the resources of its file, so it takes no "
            "--workers-differ"
        )
    if open_at is not None and (blueprint is not None or tune):
        refuse(
            "--open-at discovers the model from the cases that had ended at that time, so "
            f"it takes no {'--tune' if tune else '--blueprint'}"
        )
    if not tune and (runs is not None or workers is not None):
        refuse("--runs and --workers need --tune")
    if tune and no_run:
        refuse("--tune compares runs with LOG, so it takes no --no-run")
    for option, path in (("--out", out), ("--report", report)):
        for given, name in ((blueprint, "blueprint"), (log, "log")):
            if path and given and _logs.same_file(path, str(given)):
                refuse(
                    f"{option} {path} is the {name} that was given; name another file"
                )
    if report is not None and (
        report.resolve() == out.resolve() or _logs.same_file(report, str(out))
    ):
        refuse(f"--out and --report both name {out}; name two files")
    names = _names(task or [])
    for path in (out, report):
        if path is not None and path.exists() and not force:
            refuse(f"{path} exists; name another file, or give --force to replace it")
    hold_warning(ctx)
    columns = Columns(case, activity, start, end, enabled, resource)
    events = _logs.read(log, columns, _logs.zone_of(timezone), case_object)
    moment = None if open_at is None else _moment(open_at, _logs.zone_of(timezone))
    if workers_differ and all(each.resource is None for each in events.activities):
        refuse(
            "--workers-differ needs to know who did each activity; name the column "
            "with --resource"
        )
    limits: Dict[str, Any] = {
        "noise": noise,
        "overlap": overlap,
        "workers_differ": workers_differ or None,
    }
    options = _Options(
        file_name(log),
        not no_payloads,
        {name: value for name, value in limits.items() if value is not None},
    )
    if tune:
        text, found = _tuned(
            events, blueprint, names, options, runs or 100, workers or 1
        )
    else:
        text, found = _found(
            events, blueprint, names, options, run=not no_run, open_at=moment
        )
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8")
    if report is None:
        typer.echo(found)
    else:
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(found, encoding="utf-8")
        typer.echo(f"Wrote {report}")
    typer.echo(f"Wrote {out}")


def _found(
    events: "EventLog",
    blueprint: Optional[Path],
    names: Dict[str, str],
    options: "_Options",
    *,
    run: bool,
    open_at: Optional[float],
) -> Tuple[str, str]:
    """The text of the blueprint, and the report."""
    from desflow.mining.discover import discover
    from desflow.mining.measure import measure, read_blueprint
    from desflow.mining.report import measured_report, report
    from desflow.mining.settings import Settings

    try:
        if blueprint is not None:
            measured = measure(
                events, read_blueprint(blueprint), names, source=options.source, run=run
            )
            return measured.text, measured_report(measured)
        found = discover(
            events,
            settings=Settings(**options.limits),
            source=options.source,
            run=run,
            payloads=options.payloads,
            open_at=open_at,
        )
        return found.text, report(found)
    except (ValueError, ImportError) as exc:
        refuse(str(exc))


def _tuned(
    events: "EventLog",
    blueprint: Optional[Path],
    names: Dict[str, str],
    options: "_Options",
    runs: int,
    workers: int,
) -> Tuple[str, str]:
    """The text of the tuned blueprint, and the report."""
    from concurrent.futures import BrokenExecutor

    from desflow.mining.measure import read_blueprint
    from desflow.mining.report import tuned_report
    from desflow.mining.settings import Settings
    from desflow.mining.tune import Given, tune

    try:
        found = tune(
            events,
            given=None
            if blueprint is None
            else Given(read_blueprint(blueprint), names),
            settings=Settings(**options.limits),
            fixed=tuple(options.limits),
            source=options.source,
            payloads=options.payloads,
            runs=runs,
            workers=workers,
            say=lambda text: typer.echo(text, err=True),
        )
        return found.model.text, tuned_report(found)
    except BrokenExecutor:
        refuse(
            "a process that ran the model was ended from outside, which happens when the "
            "memory is used up; give fewer --workers"
        )
    except (ValueError, ImportError) as exc:
        refuse(str(exc))


@dataclass(frozen=True)
class _Options:
    """The name of the log, whether to write payloads, and the limits that were given."""

    source: str
    payloads: bool
    limits: Dict[str, Any]


def _moment(text: str, zone: tzinfo) -> float:
    """The time of `--open-at` in seconds since 1970."""
    from desflow.mining.readers import Clock

    try:
        return Clock(zone).seconds(text)
    except ValueError as exc:
        refuse(f"--open-at: {exc}")


def _names(pairs: List[str]) -> Dict[str, str]:
    found = {}
    for pair in pairs:
        activity, separator, task = pair.rpartition("=")
        if not separator or not activity or not task:
            refuse(f"--task {pair!r} is not ACTIVITY=TASK")
        found[activity] = task
    return found
