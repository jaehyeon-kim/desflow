"""`desflow compare`: how far one event log is from another."""

import json
from enum import Enum
from pathlib import Path
from typing import Annotated, Any, Dict, List, Optional

import typer

from desflow.cli import _logs
from desflow.cli._common import refuse

# The examples --help prints after the options, as odctl's help does
_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Compare a real log with the records of a run[/dim]\n
  $ [bold cyan]desflow compare orders.csv data/events.parquet[/bold cyan]\n\n
  [dim]# Name the columns of the real log[/dim]\n
  $ [bold cyan]desflow compare orders.csv data/ --case order_id --end finished_at[/bold cyan]\n\n
  [dim]# Say which workers belong to which pool of the model[/dim]\n
  $ [bold cyan]desflow compare orders.csv data/ --pools pools.yaml[/bold cyan]\n\n
  [dim]# Show the distance of every field[/dim]\n
  $ [bold cyan]desflow compare orders.csv data/ --fields all[/bold cyan]
"""


class Fields(str, Enum):
    """Which rows for fields the table has."""

    ALL = "all"
    NONE = "none"


def register(app: typer.Typer) -> None:
    """Adds the `compare` command to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("compare", rich_help_panel="Event Logs", epilog=_EPILOG)(_compare)


def _compare(
    log: _logs.LogFile,
    simulated: Annotated[
        Path,
        typer.Argument(
            help="The log to compare it with, often the records of a run, in any of "
            "the same forms.",
            metavar="SIMULATED",
            exists=True,
            readable=True,
        ),
    ],
    case: _logs.CaseColumn = None,
    activity: _logs.ActivityColumn = None,
    start: _logs.StartColumn = None,
    end: _logs.EndColumn = None,
    enabled: _logs.EnabledColumn = None,
    resource: _logs.ResourceColumn = None,
    case_object: _logs.CaseObject = None,
    timezone: _logs.Timezone = "UTC",
    pools: Annotated[
        Optional[Path],
        typer.Option(
            metavar="FILE",
            help="A YAML file with the resources of each pool, such as "
            "'clerks: [Ann, Bob]', when LOG names workers and SIMULATED names pools.",
            exists=True,
            dir_okay=False,
        ),
    ] = None,
    ignore: Annotated[
        Optional[List[str]],
        typer.Option(
            metavar="ACTIVITY",
            help="Leave this activity out of both logs. Repeat it for several.",
        ),
    ] = None,
    fields: Annotated[
        Optional[Fields],
        typer.Option(
            help="Show a row for every field of the payloads, or for none. By default "
            "the 10 that are farthest above their noise are shown.",
        ),
    ] = None,
    as_json: Annotated[
        bool, typer.Option("--json", help="Print the result as JSON (experimental).")
    ] = False,
) -> None:
    """Compare LOG with SIMULATED: the order of activities, arrivals, cycle times, resource use and the fields of the payloads. A distance of 0 means equal."""
    from desflow.mining import Columns, compare_logs

    columns = Columns(case, activity, start, end, enabled, resource)
    zone = _logs.zone_of(timezone)
    logs = [log, simulated]
    objects = [case_object if _logs.has_objects(path) else None for path in logs]
    if case_object is not None and not any(objects):
        refuse("--object chooses the case of an OCEL file, and neither log is one")
    first, second = (
        _logs.read(path, columns, zone, of)
        for path, of in zip(logs, objects, strict=True)
    )
    try:
        result = compare_logs(
            first,
            second,
            pools=None if pools is None else _read_pools(pools),
            ignore=ignore or (),
            fields=fields is not Fields.NONE,
        )
    except (ValueError, ImportError) as exc:
        refuse(str(exc))
    if as_json:
        typer.echo(json.dumps(result.to_dict(), indent=2))
    elif fields is None:
        typer.echo(result.text())
    else:
        typer.echo(result.text(None))


def _read_pools(path: Path) -> Dict[str, List[str]]:
    import yaml

    try:
        content: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (yaml.YAMLError, UnicodeDecodeError) as exc:
        refuse(f"{path} is not a YAML file: {exc}")
    if not isinstance(content, dict) or not all(
        isinstance(names, list) for names in content.values()
    ):
        refuse(f"{path} must hold a list of resources for each pool")
    return {str(pool): [str(name) for name in names] for pool, names in content.items()}
