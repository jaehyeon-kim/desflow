"""`desflow fit`: writes a blueprint of one step of an event log."""

from pathlib import Path
from typing import Annotated, Any, Dict, Optional

import typer

from desflow.cli import _logs
from desflow.cli._common import hold_warning, parse_until, refuse

# The examples --help prints after the options, as odctl's help does
_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Write fitted.yaml, a blueprint of the packing in a log, and print the report[/dim]\n
  $ [bold cyan]desflow fit shop_log.csv --activity pack[/bold cyan]\n\n
  [dim]# Name the columns and the file[/dim]\n
  $ [bold cyan]desflow fit orders.csv --activity pack --case order_id --out pack.yaml[/bold cyan]\n\n
  [dim]# Say how often a case comes and how many are served at once[/dim]\n
  $ [bold cyan]desflow fit shop_log.csv --activity pack --every 10min --capacity 2[/bold cyan]\n\n
  [dim]# Read a log in cloud storage, or the one that a YAML file describes[/dim]\n
  $ [bold cyan]desflow fit s3://shop/orders.parquet --activity pack[/bold cyan]\n
  $ [bold cyan]desflow fit orders-table.yaml --activity pack[/bold cyan]
"""
_DEPRECATED = (
    "Warning: --column is deprecated. Give --activity and an event log, and desflow fit "
    "writes a blueprint that runs"
)


def register(app: typer.Typer) -> None:
    """Adds the `fit` command to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("fit", rich_help_panel="Event Logs", epilog=_EPILOG)(_fit)


def _fit(
    ctx: typer.Context,
    # 1.0 has the argument under this name
    file: Annotated[str, typer.Argument(help=_logs.LOG_HELP, metavar="LOG")],
    step: Annotated[
        Optional[str],
        typer.Option(
            "--activity",
            metavar="STEP",
            help="The step of the log to fit, such as pack. Without it, the steps of LOG "
            "are listed.",
        ),
    ] = None,
    every: Annotated[
        Optional[str],
        typer.Option(
            metavar="TIME",
            help="The mean time between two cases, such as 10min, in the place of what "
            "LOG shows.",
        ),
    ] = None,
    capacity: Annotated[
        Optional[int],
        typer.Option(
            min=1,
            help="How many cases the step can serve at once, in the place of what LOG "
            "shows.",
        ),
    ] = None,
    column: Annotated[
        Optional[str],
        typer.Option(
            metavar="NAME",
            help="Deprecated: fit a column of a CSV file, and write only the settings of "
            "the best family.",
        ),
    ] = None,
    unit: Annotated[
        str,
        typer.Option(
            help="The unit of --lower and --upper: ms, s, min or h. With --column, the "
            "unit of the data."
        ),
    ] = "s",
    candidates: Annotated[
        Optional[str],
        typer.Option(
            metavar="NAMES",
            help="The families to try, separated by commas. Defaults to every family.",
        ),
    ] = None,
    lower: Annotated[
        Optional[float], typer.Option(help="The lowest plausible time.")
    ] = None,
    upper: Annotated[
        Optional[float], typer.Option(help="The highest plausible time.")
    ] = None,
    bins: Annotated[
        Optional[int],
        typer.Option(
            min=1,
            help="How many bins the histogram of the times has, 20 by default.",
        ),
    ] = None,
    min_count: Annotated[
        int, typer.Option(min=1, help="The fewest values a family is fitted to.")
    ] = 20,
    tolerance: Annotated[
        float,
        typer.Option(
            help="How far a fitted mean and standard deviation may be from the "
            "data's, as a share of the data's.",
        ),
    ] = 0.25,
    drop_invalid: Annotated[
        bool,
        typer.Option(
            help="Leave out the times that are not between --lower and --upper, rather "
            "than stopping."
        ),
    ] = False,
    no_run: Annotated[
        bool,
        typer.Option(
            "--no-run",
            help="Do not run the blueprint to compare its records with LOG.",
        ),
    ] = False,
    out: Annotated[
        Optional[Path],
        typer.Option(
            metavar="FILE",
            help="Write the blueprint here, fitted.yaml by default. With --column, write "
            "the settings of the best family.",
        ),
    ] = None,
    plot: Annotated[
        Optional[Path],
        typer.Option(
            metavar="FILE",
            help="Draw the times against the best family, as a PNG.",
        ),
    ] = None,
    force: Annotated[
        bool, typer.Option("--force", help="Write over a blueprint that exists.")
    ] = False,
    case: _logs.CaseColumn = None,
    activity_column: Annotated[
        Optional[str],
        typer.Option(
            "--activity-column",
            metavar="NAME",
            help="The column of the activity, activity by default.",
            rich_help_panel="Columns of the Log",
        ),
    ] = None,
    start: _logs.StartColumn = None,
    end: _logs.EndColumn = None,
    enabled: _logs.EnabledColumn = None,
    resource: _logs.ResourceColumn = None,
    case_object: _logs.CaseObject = None,
    timezone: _logs.Timezone = "UTC",
) -> None:
    """Write a blueprint of one step of LOG: the distribution of its times, how often a case reaches it, and who does it."""
    options: Dict[str, Any] = {
        "unit": unit,
        "candidates": (
            [name.strip() for name in candidates.split(",")] if candidates else None
        ),
        "lower": lower,
        "upper": upper,
        "bins": bins,
        "min_count": min_count,
        "tolerance": tolerance,
        "drop_invalid": drop_invalid,
    }
    log = _logs.existing(file)
    if out is not None and out.is_dir():
        refuse(f"--out {out} is a folder; name a file")
    if column is not None:
        of_a_log = {
            "--activity": step,
            "--every": every,
            "--capacity": capacity,
            "--no-run": no_run,
            "--force": force,
            "--case": case,
            "--activity-column": activity_column,
            "--start": start,
            "--end": end,
            "--enabled": enabled,
            "--resource": resource,
            "--object": case_object,
            "--timezone": timezone != "UTC",
        }
        for name, value in of_a_log.items():
            if value is not None and value is not False:
                refuse(f"--column fits a column of a CSV file, so it takes no {name}")
        _fit_column(log, column, options, out, plot)
        return
    from desflow.mining import Columns
    from desflow.mining.report import step_report
    from desflow.mining.sources import file_name
    from desflow.mining.step import fit_step, names_of

    out = out or Path("fitted.yaml")
    if _logs.same_file(out, log):
        refuse(f"--out {out} is the log that was given; name another file")
    if step is not None and out.exists() and not force:
        refuse(f"{out} exists; name another file, or give --force to replace it")
    seconds = parse_until(every, ends=True)
    if seconds is not None and seconds <= 0:
        refuse("--every is a time above 0")
    hold_warning(ctx)
    columns = Columns(case, activity_column, start, end, enabled, resource)
    events = _logs.read(log, columns, _logs.zone_of(timezone), case_object)
    if step is None:
        refuse(f"give --activity, the step to fit; {log} has {names_of(events)}")
    try:
        found = fit_step(
            events,
            step,
            every=seconds,
            capacity=capacity,
            source=file_name(log),
            run=not no_run,
            **options,
        )
    except (ValueError, ImportError) as exc:
        refuse(str(exc))
    typer.echo(step_report(found))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(found.text, encoding="utf-8")
    typer.echo(f"Wrote {out}")
    if plot is not None:
        found.result.plot(plot, found.service.settings["dist"])
        typer.echo(f"Wrote {plot}")


def _fit_column(
    log: str,
    column: str,
    options: Dict[str, Any],
    out: Optional[Path],
    plot: Optional[Path],
) -> None:
    """Fits a column of a CSV file, and exits 1 if no family is usable."""
    from desflow.analysis.fit import fit_column, read_column
    from desflow.mining.sources import is_url

    if is_url(log):
        refuse(f"--column reads a CSV file on this computer, and {log} is not one")
    file = Path(_logs.existing_file(log))
    typer.echo(_DEPRECATED, err=True)
    try:
        result = fit_column(read_column(file, column), **options)
    except (ValueError, ImportError) as exc:
        refuse(str(exc))
    typer.echo(result.text())
    if result.best is None:
        raise typer.Exit(code=1)
    if out is not None:
        out.parent.mkdir(parents=True, exist_ok=True)
        text = result.yaml(source=f"{file.name}, column {column}")
        out.write_text(text, encoding="utf-8")
        typer.echo(f"Wrote {out}")
    if plot is not None:
        result.plot(plot)
        typer.echo(f"Wrote {plot}")
