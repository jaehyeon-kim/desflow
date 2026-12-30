"""Replaces the values of secrets with `***` in what a run prints and reports."""

import json
import os
import re
import sys
import threading
from pathlib import Path
from typing import Any, Iterable, Set, Union
from urllib.parse import quote, quote_plus

import yaml

from desflow.server.child import output

MASK = "***"
# A shorter value would hide ordinary text
SHORTEST = 5
_LONGEST_LINE = 65_536
# The words of the messages between a run and the server, which the server reads
_WORDS = frozenset(
    "type status sim_id seed values progress sim_ts last_step_at entries "
    "changes_not_stored events telemetry dropped history omitted_paths series interval "
    "points records stream_type event label trace path_id value change applied_at path "
    "key removed old new source actor reason user model ingress scenario schedule "
    "initial answer command_id applied rejected requested closing batches limit "
    "timestamp task instance movements start end complete entities resources stores "
    "containers arrival steps phases status wait service finished failed ended "
    "unfinished abandoned balked reneged observation number data measured".split()
)

# Where a message has the values of the model. The other numbers, such as the time and
# the counts, are the server's own
_OF_THE_MODEL = frozenset("value values old new initial".split())


def is_hidden(value: str) -> bool:
    """Whether a value is long enough to be hidden.

    Args:
        value: The value of a secret.
    """
    return any(len(line.strip()) >= SHORTEST for line in value.splitlines())


def _forms(value: str) -> Set[str]:
    """The ways a value is written in a log: as it is, line by line, in an address, in
    JSON and in Python's `repr`."""
    found = set()
    for text in {value, value.strip(), *(line.strip() for line in value.splitlines())}:
        found |= {
            text,
            quote(text),
            quote(text, safe=""),
            quote_plus(text),
            quote(text, safe=" +"),
            # What the login of an address may hold as it is
            quote(text, safe="!$&'()*+,;="),
            json.dumps(text)[1:-1],
            json.dumps(text, ensure_ascii=False)[1:-1],
            repr(text)[1:-1],
        }
    return {form for form in found if len(form) >= SHORTEST}


def _numbers(value: str) -> Set[Union[int, float]]:
    """The number that a value of digits is in a blueprint which reads it without
    quotes."""
    found: Set[Union[int, float]] = set()
    for read in (yaml.safe_load, int, float):
        try:
            number = read(value.strip())
        except (ValueError, OverflowError, yaml.YAMLError):
            continue
        if type(number) in (int, float) and len(repr(number)) >= SHORTEST:
            found.add(number)
    return found


def _fits(number: Union[int, float]) -> bool:
    """Whether a number can be a float."""
    return isinstance(number, float) or abs(number) <= sys.float_info.max


class Hider:
    """Replaces the values of secrets.

    Args:
        values: The values.
    """

    def __init__(self, values: Iterable[str]):
        values = [value for value in values if is_hidden(value)]
        self._numbers = {one for value in values for one in _numbers(value)}
        forms = {form for value in values for form in _forms(value)}
        in_json = forms | {json.dumps(f, ensure_ascii=False)[1:-1] for f in forms}
        # A large whole number can come as `1e+20`
        in_json |= {repr(number) for number in self._numbers}
        in_json |= {repr(float(number)) for number in self._numbers if _fits(number)}
        self._text = _either(forms)
        self._bytes = re.compile(self._text.pattern.encode("utf-8", "replace"))
        self._json = re.compile(_either(in_json).pattern.encode("utf-8", "replace"))
        self._longest = max((len(form.encode()) for form in forms), default=1)

    def text(self, text: str) -> str:
        """A text without the values.

        Args:
            text: The text.
        """
        return self._text.sub(MASK, text)

    def lines(self, data: bytes) -> bytes:
        """Whole lines of a log without the values.

        Args:
            data: The lines.
        """
        return self._bytes.sub(MASK.encode(), data)

    def cut(self, data: bytes) -> int:
        """Where a line that is not complete can be cut without cutting a value.

        Args:
            data: The start of the line.
        """
        if len(data) <= max(_LONGEST_LINE, 2 * self._longest):
            return 0
        end = len(data) - self._longest + 1
        for found in self._bytes.finditer(data):
            if found.start() < end < found.end():
                return found.start()
        return end

    def messages(self, data: bytes, messages: Any) -> Any:
        """The messages of a run without the values.

        Args:
            data: The messages as they came, which are searched first, because most
                hold no value.
            messages: The same, decoded.
        """
        if not self._json.search(data):
            return messages
        # The server made the id of a command itself, and finds the command by it
        kept = "command_id"
        return [
            {**self._hidden(one), kept: one[kept]}
            if isinstance(one, dict) and kept in one
            else self._hidden(one)
            for one in messages
        ]

    def _hidden(self, value: Any, of_the_model: bool = False) -> Any:
        if isinstance(value, str):
            # A value of the model can be one of the server's own words
            own = value in _WORDS and not of_the_model
            return value if own else self.text(value)
        if isinstance(value, list):
            return [self._hidden(item, of_the_model) for item in value]
        if isinstance(value, dict):
            # The readings of a run are numbers, which the charts draw
            reading = value.get("stream_type") == "telemetry"
            return {
                self._hidden(key): self._hidden(
                    item, not reading and (of_the_model or key in _OF_THE_MODEL)
                )
                for key, item in value.items()
            }
        if of_the_model and type(value) in (int, float) and value in self._numbers:
            return MASK
        return value


def _either(forms: Iterable[str]) -> "re.Pattern[str]":
    """Finds any of the texts, a longer one before one that it starts with."""
    ordered = sorted(forms, key=lambda form: (-len(form), form))
    # Without a text it finds nothing
    return re.compile("|".join(map(re.escape, ordered)) or r"(?!)")


class HiddenLog:
    """The log of a run that has secrets. The run writes to a pipe, and a thread that does
    nothing else copies it to the file without the values, so a slow database never
    holds the run up.

    Args:
        path: The log file.
        hider: What replaces the values.

    Attributes:
        end: The end of the pipe that the process gets, as an argument.
    """

    def __init__(self, path: Path, hider: Hider):
        self._path = path
        self._hider = hider
        self._from, to = os.pipe()
        self.end = output.PipeEnd(to)
        self._thread = threading.Thread(target=self._copy, daemon=True)

    def start(self) -> None:
        """Begins to copy, once the process has its end of the pipe or did not start."""
        # The pipe ends when the last copy is closed
        os.close(self.end.descriptor)
        self._thread.start()

    def wait(self, seconds: float) -> None:
        """Waits until everything is in the file. A process that the model started can
        hold the pipe open, so the wait has a limit.

        Args:
            seconds: How long at most.
        """
        self._thread.join(seconds)

    def _copy(self) -> None:
        rest = b""
        with open(self._from, "rb", buffering=0) as pipe:
            while data := pipe.read(_LONGEST_LINE):
                rest += data
                end = rest.rfind(b"\n") + 1
                end += self._hider.cut(rest[end:])
                self._write(rest[:end])
                rest = rest[end:]
            self._write(rest)

    def _write(self, data: bytes) -> None:
        if not data:
            return
        try:
            with open(self._path, "ab") as log:
                log.write(self._hider.lines(data))
        except OSError:
            pass  # a full disk; the run goes on, as its output is still read
