"""Writes a blueprint as YAML, and runs one to get its records as an event log."""

import re
import tempfile
from datetime import datetime, tzinfo
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Sequence, Union

import yaml

from desflow.builder.context import SimulationContext, parts_of
from desflow.core.observer import RunObserver
from desflow.mining.events import EventLog
from desflow.mining.records import read_records

# PyYAML ends a line after the first word that passes this, so no line passes 88
_WIDTH = 70
# The longest mapping that is written on one line
_INLINE = 80
_TIME_OF_DAY = re.compile(r"\d\d:\d\d")


class _Dumper(yaml.SafeDumper):
    """Writes a short mapping on one line, and indents the items of a list."""

    def increase_indent(self, flow: bool = False, indentless: bool = False) -> None:
        super().increase_indent(flow, False)

    def ignore_aliases(self, data: Any) -> bool:
        return True


def _short(value: Any) -> bool:
    if isinstance(value, Mapping):
        return all(not isinstance(each, (Mapping, list)) for each in value.values())
    return isinstance(value, list) and all(
        not isinstance(each, (Mapping, list)) for each in value
    )


def _mapping(dumper: yaml.SafeDumper, data: Dict[str, Any]) -> yaml.Node:
    size = sum(len(str(key)) + len(str(value)) + 4 for key, value in data.items())
    inline = _short(data) and size <= _INLINE
    return dumper.represent_mapping("tag:yaml.org,2002:map", data, flow_style=inline)


def _list(dumper: yaml.SafeDumper, data: List[Any]) -> yaml.Node:
    return dumper.represent_sequence(
        "tag:yaml.org,2002:seq", data, flow_style=_short(data)
    )


def _text(dumper: yaml.SafeDumper, data: str) -> yaml.Node:
    # YAML reads some times of day as numbers, so all of them have quotes
    style = "'" if _TIME_OF_DAY.fullmatch(data) else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style=style)


_Dumper.add_representer(str, _text)
_Dumper.add_representer(dict, _mapping)
_Dumper.add_representer(list, _list)


def to_yaml(blueprint: Mapping[str, Any], header: Sequence[str] = ()) -> str:
    """
    The blueprint as YAML, with an empty line between its sections.

    Args:
        blueprint: The sections of the blueprint. An empty one is left out.
        header: Lines of text to write as comments at the top.

    Returns:
        str: The text of the file.
    """
    parts = [
        yaml.dump(
            {name: section},
            Dumper=_Dumper,
            sort_keys=False,
            allow_unicode=True,
            width=_WIDTH,
        )
        for name, section in blueprint.items()
        if section
    ]
    comment = "".join(f"# {line}".rstrip() + "\n" for line in header)
    return "\n".join([*([comment] if comment else []), *parts])


def as_written(value: Any) -> Any:
    """
    Writes `$${` for each `${` of a text, so that the name of an activity is not read as
    an environment variable.

    Args:
        value: A text, or a list or a mapping that holds texts.

    Returns:
        Any: The value with its texts changed.
    """
    if isinstance(value, str):
        return value.replace("${", "$${")
    if isinstance(value, Mapping):
        return {as_written(key): as_written(each) for key, each in value.items()}
    if isinstance(value, (list, tuple)):
        return [as_written(each) for each in value]
    return value


def simulate(blueprint: Union[str, Path], zone: tzinfo, seed: int) -> EventLog:
    """
    Runs a blueprint in memory and returns its records as an event log.

    Args:
        blueprint: The path of the blueprint, or its text.
        zone: The time zone of the log.
        seed: The seed of the run.

    Returns:
        EventLog: The activities that ended.
    """
    records: List[Dict[str, Any]] = []

    def keep(record: Dict[str, Any]) -> None:
        if record["stream_type"] == "event":
            records.append(record)

    if isinstance(blueprint, str):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "blueprint.yaml"
            path.write_text(blueprint, encoding="utf-8")
            try:
                _run(SimulationContext.from_yaml(str(path)), keep, seed)
            except Exception as exc:
                # The reader has no such file, and its lines are not those of theirs
                place = re.escape(str(path)) + r"(:\d+)*"
                raise ValueError(re.sub(place, "the blueprint", str(exc))) from exc
    else:
        _run(SimulationContext.from_yaml(str(blueprint)), keep, seed)
    return read_records(
        records, lambda text: datetime.fromisoformat(text).timestamp(), zone
    )


def _run(
    context: SimulationContext, keep: Callable[[Dict[str, Any]], None], seed: int
) -> None:
    parts_of(context).defaults.observer = RunObserver(
        on_record=keep,
        before_step=lambda: None,
        while_waiting=lambda: False,
        on_close=lambda: None,
        stats_level="none",
    )
    context.start(seed=seed)
    context.finish()
