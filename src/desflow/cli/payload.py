"""`desflow payload`: writes a blueprint from sample records or a schema."""

from pathlib import Path
from typing import Annotated, Optional

import typer

from desflow.cli import _logs
from desflow.cli._common import refuse

# The examples --help prints after the options, as odctl's help does
_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Write payload.yaml from sample records[/dim]\n
  $ [bold cyan]desflow payload orders.jsonl[/bold cyan]\n\n
  [dim]# Give each kind of record a task of its own[/dim]\n
  $ [bold cyan]desflow payload events.jsonl --by event_type --out events.yaml[/bold cyan]\n\n
  [dim]# Write it from an Avro schema or a JSON Schema[/dim]\n
  $ [bold cyan]desflow payload order.avsc[/bold cyan]
"""


def register(app: typer.Typer) -> None:
    """Adds the `payload` command to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("payload", rich_help_panel="Event Logs", epilog=_EPILOG)(_payload)


def _payload(
    file: Annotated[
        str,
        typer.Argument(
            help="Sample records in a .json, .jsonl, .csv or .parquet file, a JSON "
            "Schema in a .json file, or an Avro schema in an .avsc file. Each can be in "
            "cloud storage (s3://, gs://, abfs://). A .yaml file describes records in "
            "PostgreSQL, Iceberg or Kafka.",
            metavar="FILE",
            callback=_logs.existing_file,
        ),
    ],
    out: Annotated[
        Path,
        typer.Option(metavar="FILE", help="Write the blueprint here.", dir_okay=False),
    ] = Path("payload.yaml"),
    by: Annotated[
        Optional[str],
        typer.Option(
            metavar="FIELD",
            help="The field that tells the kinds of record apart. Each kind gets a "
            "task.",
        ),
    ] = None,
    force: Annotated[
        bool, typer.Option("--force", help="Write over a file that exists.")
    ] = False,
) -> None:
    """Write a blueprint that makes records like those of FILE, with no event log. It prints how each field was found."""
    from desflow.mining.report import fields_text
    from desflow.mining.samples import write_payload

    if _logs.same_file(out, file):
        refuse(f"--out {out} is the file that was given; name another file")
    if out.exists() and not force:
        refuse(f"{out} exists; name another file, or give --force to replace it")
    try:
        found = write_payload(file, by)
    except (ValueError, ImportError, OSError) as exc:
        refuse(str(exc))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(found.text, encoding="utf-8")
    typer.echo(fields_text(found.rows))
    for note in found.notes:
        typer.echo(f"\n{note}")
    typer.echo(f"\nWrote {out}")
