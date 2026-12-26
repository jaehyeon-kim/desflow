"""The options with which a command reads an event log."""

from datetime import tzinfo
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import typer

from desflow.cli._common import refuse

if TYPE_CHECKING:
    from desflow.mining import Columns, EventLog

_PANEL = "Columns of the Log"

LogFile = Annotated[
    Path,
    typer.Argument(
        help="An event log: a .csv, .parquet, .jsonl or .xes file, or a folder of "
        "Parquet or JSON Lines files that a run wrote.",
        metavar="LOG",
        exists=True,
        readable=True,
    ),
]
CaseColumn = Annotated[
    Optional[str],
    typer.Option(
        "--case",
        metavar="NAME",
        help="The column of the case, case_id by default.",
        rich_help_panel=_PANEL,
    ),
]
ActivityColumn = Annotated[
    Optional[str],
    typer.Option(
        "--activity",
        metavar="NAME",
        help="The column of the activity, activity by default.",
        rich_help_panel=_PANEL,
    ),
]
StartColumn = Annotated[
    Optional[str],
    typer.Option(
        "--start",
        metavar="NAME",
        help="The column of the start time, start_time by default. A log can have none.",
        rich_help_panel=_PANEL,
    ),
]
EndColumn = Annotated[
    Optional[str],
    typer.Option(
        "--end",
        metavar="NAME",
        help="The column of the end time, end_time by default.",
        rich_help_panel=_PANEL,
    ),
]
EnabledColumn = Annotated[
    Optional[str],
    typer.Option(
        "--enabled",
        metavar="NAME",
        help="The column of the time at which the activity could have started, "
        "enabled_time by default. A log can have none.",
        rich_help_panel=_PANEL,
    ),
]
ResourceColumn = Annotated[
    Optional[str],
    typer.Option(
        "--resource",
        metavar="NAME",
        help="The column of the resource, resource by default. A log can have none.",
        rich_help_panel=_PANEL,
    ),
]
Timezone = Annotated[
    str,
    typer.Option(
        metavar="NAME",
        help="The time zone of times that have none, and of the hours of the day, "
        "such as Australia/Sydney.",
    ),
]


def zone_of(name: str) -> tzinfo:
    """The time zone called `name`; a name that no zone has ends the command."""
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        refuse(
            f"--timezone: there is no time zone {name!r}; use one such as Asia/Seoul"
        )


def read(path: Path, columns: "Columns", zone: tzinfo) -> "EventLog":
    """Reads the log at `path`; one that cannot be read ends the command."""
    from desflow.mining import read_log

    try:
        return read_log(path, columns, zone)
    except (ValueError, ImportError, OSError) as exc:
        refuse(str(exc))
