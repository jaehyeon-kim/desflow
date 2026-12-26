"""`desflow discover`: writes a blueprint from an event log."""

from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Dict, List, Optional, Tuple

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
  [dim]# Measure the numbers of a blueprint you wrote[/dim]\n
  $ [bold cyan]desflow discover orders.csv --blueprint draft.yaml --out shop.yaml[/bold cyan]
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
    force: Annotated[
        bool, typer.Option("--force", help="Write over files that exist.")
    ] = False,
    case: _logs.CaseColumn = None,
    activity: _logs.ActivityColumn = None,
    start: _logs.StartColumn = None,
    end: _logs.EndColumn = None,
    enabled: _logs.EnabledColumn = None,
    resource: _logs.ResourceColumn = None,
    timezone: _logs.Timezone = "UTC",
) -> None:
    """Write a blueprint from LOG: its tasks, routes, service times, arrivals, resources and opening hours."""
    from desflow.mining import Columns

    out = out or Path("discovered.yaml")
    if blueprint is None and task:
        refuse("--task needs --blueprint")
    if blueprint is not None and (noise is not None or overlap is not None):
        refuse("--noise and --overlap find an order, and --blueprint gives one")
    for option, path in (("--out", out), ("--report", report)):
        for given, name in ((blueprint, "blueprint"), (log, "log")):
            if path and given and path.exists() and path.samefile(given):
                refuse(
                    f"{option} {path} is the {name} that was given; name another file"
                )
    if report is not None and report.resolve() == out.resolve():
        refuse(f"--out and --report both name {out}; name two files")
    names = _names(task or [])
    for path in (out, report):
        if path is not None and path.exists() and not force:
            refuse(f"{path} exists; name another file, or give --force to replace it")
    hold_warning(ctx)
    columns = Columns(case, activity, start, end, enabled, resource)
    events = _logs.read(log, columns, _logs.zone_of(timezone))
    text, found = _found(
        events, blueprint, names, noise, overlap, source=log.name, run=not no_run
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
    noise: Optional[float],
    overlap: Optional[float],
    *,
    source: str,
    run: bool,
) -> Tuple[str, str]:
    """The text of the blueprint, and the report."""
    from desflow.mining.discover import discover
    from desflow.mining.measure import measure, read_blueprint
    from desflow.mining.miner import NOISE, OVERLAP
    from desflow.mining.report import measured_report, report

    try:
        if blueprint is not None:
            measured = measure(
                events, read_blueprint(blueprint), names, source=source, run=run
            )
            return measured.text, measured_report(measured)
        found = discover(
            events,
            noise=NOISE if noise is None else noise,
            overlap=OVERLAP if overlap is None else overlap,
            source=source,
            run=run,
        )
        return found.text, report(found)
    except (ValueError, ImportError) as exc:
        refuse(str(exc))


def _names(pairs: List[str]) -> Dict[str, str]:
    found = {}
    for pair in pairs:
        activity, separator, task = pair.rpartition("=")
        if not separator or not activity or not task:
            refuse(f"--task {pair!r} is not ACTIVITY=TASK")
        found[activity] = task
    return found
