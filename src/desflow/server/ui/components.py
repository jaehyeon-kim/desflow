"""The parts more than one page uses."""

import contextlib
import json
import logging
from datetime import datetime
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Sequence

from nicegui import events, ui
from pydantic import ValidationError

from desflow.server import schemas, services
from desflow.server.db import utc_now
from desflow.server.errors import Invalid, ServerError, problems
from desflow.server.ui.layout import Pages

logger = logging.getLogger(__name__)

# The word, and the tone in desflow.css, of the status of a version and of a run
STATUSES = {
    "ok": ("Ready", "good"),
    "pending": ("Being read", "waits"),
    "error": ("Cannot run", "failed"),
    "queued": ("Queued", "waits"),
    "starting": ("Starting", "run"),
    "running": ("Running", "run"),
    "stopping": ("Stopping", "waits"),
    "finished": ("Finished", "good"),
    "stopped": ("Stopped", "stopped"),
    "cancelled": ("Cancelled", "stopped"),
    "failed": ("Failed", "failed"),
    "lost": ("Lost", "lost"),
}


@contextlib.contextmanager
def told() -> Iterator[None]:
    """Shows the reason when the server refuses or cannot do what the block asks."""
    try:
        yield
        return
    except ServerError as exc:
        reason = str(exc)
    except ValidationError as exc:
        reason = problems(exc)
    except Exception as exc:
        logger.exception("A page could not do what was asked")
        reason = f"The server could not do this: {exc or type(exc).__name__}"
    ui.notify(reason, type="negative", multi_line=True, close_button=True)


class Tag(ui.label):
    """A status as a colour, an icon and a word.

    Args:
        status: A key of `STATUSES`.
    """

    def __init__(self, status: str):
        super().__init__()
        self.classes("df-tag")
        self._tone = ""
        self.show(status)

    def show(self, status: str) -> None:
        """Changes the status.

        Args:
            status: A key of `STATUSES`.
        """
        word, tone = STATUSES[status]
        self.text = word
        self.classes(remove=self._tone, add=f"df-{tone}")
        self._tone = f"df-{tone}"


# --- Texts ---


def when(moment: Optional[datetime]) -> str:
    """A time as the pages show it, in UTC.

    Args:
        moment: The time, or None.
    """
    return "" if moment is None else f"{moment:%Y-%m-%d %H:%M:%S}"


def exact(moment: Optional[datetime]) -> str:
    """A time with its zone, for a tooltip, or nothing when there is none.

    Args:
        moment: The time, or None.
    """
    return "" if moment is None else f"{when(moment)} UTC"


def ago(moment: Optional[datetime]) -> str:
    """How long ago a time was, or in how long it is, such as `2 hours ago`.

    Args:
        moment: The time, or None.
    """
    if moment is None:
        return ""
    seconds = (utc_now() - moment).total_seconds()
    size, unit = 1, "second"
    for more, name in ((60, "minute"), (3600, "hour"), (86400, "day")):
        if abs(seconds) >= more:
            size, unit = more, name
    count = int(abs(seconds) // size)
    if unit == "second" and count < 5:
        return "now"
    text = f"{count} {unit}{'' if count == 1 else 's'}"
    return f"{text} ago" if seconds > 0 else f"in {text}"


def length(seconds: Optional[float]) -> str:
    """A length of time in its two largest units, such as `1 h 12 min`.

    Args:
        seconds: The seconds, or None.
    """
    if seconds is None:
        return ""
    if seconds < 60:
        return f"{seconds:.3g} s"
    units = (("d", 86400), ("h", 3600), ("min", 60), ("s", 1))
    whole = round(seconds)
    first = next(i for i, (_, size) in enumerate(units) if whole >= size)
    (name, size), (small_name, small) = units[first], units[first + 1]
    count, rest = whole // size, whole % size // small
    return f"{count:,} {name}" + (f" {rest} {small_name}" if rest else "")


def reached(sim_ts: Optional[float], until: Optional[float]) -> str:
    """How far a run is, in simulation time.

    Args:
        sim_ts: Its simulation clock, or None.
        until: Where it ends, or None.
    """
    if sim_ts is None:
        return ""
    end = "no end" if until is None else length(until)
    return f"{length(sim_ts)} of {end}"


def run_name(run: schemas.RunSummary) -> str:
    """A run as people say it, such as `shop, run 12`.

    Args:
        run: The run.
    """
    return f"{run.simulation}, run {run.number}"


def started_by(run: schemas.RunSummary) -> str:
    """Who or what started a run: its schedule, or the person.

    Args:
        run: The run.
    """
    if run.schedule_name is not None:
        return f"schedule {run.schedule_name}"
    if run.started_by.startswith("schedule:"):
        return "a deleted schedule"
    return run.actor or {
        "ui": "the pages",
        "api": "the API",
        "mcp": "an agent",
        "evaluation": "an evaluation",
    }.get(run.started_by, run.started_by)


class Progress:
    """How far a run is, as a bar and in words."""

    def __init__(self) -> None:
        with ui.element("div").classes("df-progress"):
            with ui.element("div").classes("df-bar") as self._bar:
                self._done = ui.element("div")
            self._text = ui.label()

    def show(self, run: schemas.RunSummary) -> None:
        """Shows a run.

        Args:
            run: The run.
        """
        # A run without an end has no share to show
        self._bar.set_visibility(run.until is not None)
        if run.until:
            share = min((run.sim_ts or 0.0) / run.until, 1.0)
            self._done.style(f"width: {share:.1%}")
        self._text.text = reached(run.sim_ts, run.until) or "It has not started yet"


# --- Tables ---


def table_columns(titles: Mapping[str, str]) -> List[Dict[str, Any]]:
    """The columns of a table, as NiceGUI takes them.

    Args:
        titles: The title of each column, by the key of its value in a row.
    """
    return [
        {"name": name, "label": title, "field": name, "align": "left"}
        for name, title in titles.items()
    ]


def table(
    columns: Mapping[str, str],
    rows: List[Dict[str, Any]],
    key: str,
    link: str = "",
    empty: str = "",
) -> ui.table:
    """A table with statuses, links and times.

    Args:
        columns: The title of each column, by the key of its value in a row. A row can
            have `<key>_full`, which the value's tooltip shows.
        rows: The rows. With a link, each has its address as `link`.
        key: The key whose value is different in every row.
        link: The column whose values are links, or "" for none.
        empty: What a table without a row says, or "" for a standard sentence.
    """
    shown = ui.table(columns=table_columns(columns), rows=rows, row_key=key).classes(
        "w-full"
    )
    shown.props("flat wrap-cells")
    shown.props["no-data-label"] = empty or "Nothing here yet"
    shown.add_slot(
        "body-cell",
        '<q-td :props="props"><span :title="props.row[props.col.name + \'_full\']">'
        "{{ props.value }}</span></q-td>",
    )
    if link:
        shown.add_slot(
            f"body-cell-{link}",
            '<q-td :props="props"><a :href="props.row.link" class="nicegui-link">'
            "{{ props.value }}</a></q-td>",
        )
    if "status" in columns:
        shown.add_slot(
            "body-cell-status",
            '<q-td :props="props"><span v-if="props.value" :class="[\'df-tag\', \'df-\' '
            f'+ ({_in_page(STATUSES)})[props.value][1]]">'
            f"{{{{ ({_in_page(STATUSES)})[props.value][0] }}}}</span>"
            '<div v-if="props.row.error" class="df-soft df-small">'
            "{{ props.row.error }}</div></q-td>",
        )
    if "recent" in columns:
        shown.add_slot(
            "body-cell-recent",
            '<q-td :props="props"><span class="df-marks"><a v-for="run in props.value" '
            ':key="run.link" :href="run.link" :title="run.name" '
            ':aria-label="run.name" :class="\'df-\' + run.tone">'
            '<span class="df-icon"></span></a></span></q-td>',
        )
    return shown


def _in_page(value: Any) -> str:
    """A constant as JavaScript that can stand inside an attribute."""
    return json.dumps(value).replace('"', "'")


def button_cell(
    shown: ui.table, column: str, label: str, event: str, condition: str = "true"
) -> None:
    """Puts a button into a column of a table, which sends the row's key.

    Args:
        shown: The table.
        column: The column.
        label: The button's text.
        event: The event it sends.
        condition: When a row has the button, in JavaScript.
    """
    shown.add_slot(
        f"body-cell-{column}",
        f'<q-td :props="props" class="text-right"><q-btn v-if="{condition}" dense '
        f'unelevated no-caps class="df-quiet" label="{label}" '
        f"@click=\"$parent.$emit('{event}', props.key)\" /></q-td>",
    )


def recent_marks(runs: Sequence[schemas.RecentRun], name: str) -> List[Dict[str, str]]:
    """The newest runs of a simulation as marks, the oldest first.

    Args:
        runs: The runs, newest first.
        name: The simulation.
    """
    return [
        {
            "link": f"/runs/{run.run_id}",
            "name": f"{name}, run {run.number}: {STATUSES[run.status][0].lower()}",
            "tone": STATUSES[run.status][1],
        }
        for run in reversed(runs)
    ]


def run_rows(runs: Sequence[schemas.RunSummary]) -> List[Dict[str, Any]]:
    """The rows of a table of runs.

    Args:
        runs: The runs.
    """
    rows = []
    for run in runs:
        note = run.error_line or ""
        if run.not_responding_since is not None:
            note = f"Not responding since {when(run.not_responding_since)} UTC"
        took = None
        if run.started_at is not None:
            took = ((run.ended_at or utc_now()) - run.started_at).total_seconds()
        rows.append(
            {
                "run_id": run.run_id,
                "link": f"/runs/{run.run_id}",
                "name": run_name(run),
                "status": run.status,
                "error": note,
                "version": f"Version {run.version_number}",
                "reached": reached(run.sim_ts, run.until),
                "started_by": started_by(run),
                "started_by_full": run.reason,
                "created_at": ago(run.created_at),
                "created_at_full": f"{when(run.created_at)} UTC",
                "length": length(took),
            }
        )
    return rows


RUN_COLUMNS = {
    "name": "Run",
    "status": "Status",
    "version": "Version",
    "reached": "Simulation time",
    "started_by": "Started by",
    "created_at": "Created",
    "length": "Took",
}


# --- Parameters ---


def owner(entry: schemas.RegistryPath) -> str:
    """The part of the model a parameter belongs to, such as `packers`, or "".

    Args:
        entry: The parameter.
    """
    return entry.nodes[0].partition(":")[2] if entry.nodes else ""


def param_name(entry: schemas.RegistryPath) -> str:
    """A parameter with its part, such as `packers, units`.

    Args:
        entry: The parameter.
    """
    part = owner(entry)
    return f"{part}, {entry.label[0].lower()}{entry.label[1:]}" if part else entry.label


class ParamInputs:
    """One input for each parameter. An empty one leaves its parameter as it is.

    Args:
        paths: The parameters.
        grouped: Whether each part of the model has a heading.
        live: Whether the present values stand beside the inputs, and not in them.
        on_change: Called when a value is typed.
    """

    def __init__(
        self,
        paths: Sequence[schemas.RegistryPath],
        grouped: bool = True,
        live: bool = False,
        on_change: Optional[Callable[[], None]] = None,
    ):
        self._entries = {entry.path: entry for entry in paths}
        self._values = {entry.path: entry.value for entry in paths}
        self._live = live
        self._now: Dict[str, ui.label] = {}
        self._inputs: Dict[str, ui.input] = {}
        groups: Dict[str, List[schemas.RegistryPath]] = {}
        for entry in paths:
            groups.setdefault(owner(entry), []).append(entry)
        shown: List[Any] = []

        def narrow(event: events.ValueChangeEventArguments) -> None:
            wanted = event.value.lower()
            for heading, rows in shown:
                for entry, row in rows:
                    text = f"{entry.path} {param_name(entry)}".lower()
                    row.visible = wanted in text
                if heading is not None:
                    heading.visible = any(row.visible for _, row in rows)

        if len(paths) > 10:
            ui.input("Find a parameter", on_change=narrow).classes("w-full")
        for name, entries in groups.items():
            heading = None
            if grouped:
                heading = ui.label(name or "Model").classes("df-group")
            shown.append((heading, [(e, self._row(e, on_change)) for e in entries]))

    def _row(
        self, entry: schemas.RegistryPath, on_change: Optional[Callable[[], None]]
    ) -> ui.element:
        with ui.element("div").classes("df-param") as row:
            if not self._live:
                row.classes("df-short")
            with ui.element("div"):
                ui.label(entry.label)
                unit = "" if entry.unit in ("", "units", "waiting") else entry.unit
                if unit:
                    ui.label(unit).classes("df-soft df-small")
                about = f"{entry.description} {entry.path}".strip()
                ui.tooltip(about)
            if self._live:
                self._now[entry.path] = ui.label(plain(entry.value))
            box = ui.input(
                on_change=on_change,
                placeholder="" if self._live else plain(entry.value),
            )
            box.props["aria-label"] = f"New value of {param_name(entry)}"
            self._inputs[entry.path] = box.mark(entry.path)
        return row

    def show(self, values: Mapping[str, Any]) -> None:
        """Shows the current values.

        Args:
            values: The values by path.
        """
        for path, label in self._now.items():
            if path in values:
                self._values[path] = values[path]
                label.text = plain(values[path])

    def values(self) -> Dict[str, Any]:
        """The values that were typed, by path.

        Raises:
            Invalid: If one cannot be read as its type.
        """
        return {
            path: self._read(path, box.value)
            for path, box in self._inputs.items()
            if (box.value or "").strip()
        }

    def _read(self, path: str, typed: str) -> Any:
        """The value that was typed for a parameter."""
        entry, text = self._entries[path], typed.strip()
        if entry.type == "str":
            return typed
        if entry.nullable and text == "no limit":
            return None
        try:
            return json.loads(text)
        except ValueError:
            kind = {
                "int": "a whole number",
                "number": "a number",
                "bool": "true or false",
            }.get(entry.type, entry.type)
            raise Invalid(f"{param_name(entry)}: {text!r} is not {kind}") from None

    def typed(self) -> Dict[str, str]:
        """The text of each input that is not empty, by path."""
        return {path: box.value for path, box in self._inputs.items() if box.value}

    def changes(self) -> List[str]:
        """What was typed, each as a line such as `packers, units: 2 to 3`.

        Raises:
            Invalid: If a value cannot be read as its type.
        """
        return [
            f"{param_name(self._entries[path])}: {plain(self._values[path])} to "
            f"{plain(value)}"
            for path, value in self.values().items()
        ]

    def fill(self, values: Mapping[str, Any]) -> List[str]:
        """Puts values into their inputs, and gives the paths that have no input.

        Args:
            values: The values by path.
        """
        for path, value in values.items():
            if path in self._inputs:
                kind = self._entries[path].type
                self._inputs[path].value = value if kind == "str" else plain(value)
        return [path for path in values if path not in self._inputs]

    def close(self) -> None:
        """Hides the inputs, so that only the values are left."""
        for box in self._inputs.values():
            box.visible = False

    def clear(self, typed: Mapping[str, str]) -> None:
        """Empties the inputs that still hold these texts. One that was typed in
        since then keeps its text.

        Args:
            typed: The texts by path, as `typed` gave them.
        """
        for path, text in typed.items():
            if self._inputs[path].value == text:
                self._inputs[path].value = ""


def plain(value: Any) -> str:
    """A value of a parameter as text; None means that there is no limit.

    Args:
        value: The value.
    """
    return "no limit" if value is None else json.dumps(value)


# --- Upload ---


def upload_form(pages: Pages, name: Optional[str] = None) -> None:
    """The form that uploads a simulation, then shows its page.

    Args:
        pages: The pages.
        name: The simulation whose files are replaced, or None to ask for a name.
    """
    named = None if name else ui.input("Name").classes("w-full")

    async def upload(event: events.MultiUploadEventArguments) -> None:
        content = {file.name: await file.read() for file in event.files}
        chosen = name or (named.value if named else "")
        with told():
            done = await services.upload_simulation(pages.server, chosen, content)
            ui.navigate.to(
                f"/sims/{done.name}?uploaded={'known' if done.known else 'new'}"
            )
        event.sender.reset()  # type: ignore[attr-defined]

    ui.upload(
        multiple=True,
        label="One YAML or Python file, or several with a main.yaml or main.py",
        on_multi_upload=upload,
    ).props("flat").classes("w-full")
