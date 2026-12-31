"""The changes of a run as bytes, for a pipe or a store.

`pickle` is fast, but its data can name any function for the reader to call, and others may
write into a store. So the reader accepts plain values, times, decimals and UUIDs alone,
and the writer refuses anything else when it is sent.
"""

import datetime
import decimal
import io
import pickle
import uuid
import zoneinfo
from typing import Any

import numpy as np

# The types that a value can have, beside those that pickle writes without a name. Each
# is called with plain values, and does nothing but make the value
_TYPES = (
    datetime.date,
    datetime.datetime,
    datetime.time,
    datetime.timedelta,
    datetime.timezone,
    decimal.Decimal,
    uuid.UUID,
    zoneinfo.ZoneInfo,
)
_NAMES = {(kind.__module__, kind.__qualname__): kind for kind in _TYPES}


class NotData(ValueError):
    """A value that cannot go to another run, because it is not plain data."""


class _Writer(pickle.Pickler):
    """Writes plain data, and refuses a value of another type."""

    def reducer_override(self, value: Any) -> Any:
        """How to write a value that is of no plain type.

        Args:
            value: The value.
        """
        if isinstance(value, type):
            if value in _TYPES:
                return NotImplemented
        elif type(value) is zoneinfo.ZoneInfo and value.key is not None:
            return zoneinfo.ZoneInfo, (value.key,)
        elif type(value) in _TYPES:
            return NotImplemented
        raise NotData(f"{value!r:.80} is a {type(value).__name__}")


class _Reader(pickle.Unpickler):
    """Reads plain data, and refuses the name of anything else."""

    def find_class(self, module: str, name: str) -> Any:
        """The type that the data names.

        Args:
            module: Its module.
            name: Its name.

        Raises:
            NotData: If it is not one of the types of a value.
        """
        kind = _NAMES.get((module, name))
        if kind is None:
            raise NotData(f"{module}.{name} is not data")
        return kind


def _plain(value: Any) -> Any:
    """A value with its NumPy numbers and its subclasses of plain types as those types."""
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, np.ndarray):
        return value.tolist()
    kind: Any
    if isinstance(value, str):
        return str.__str__(value)  # str() gives `Status.PAID` for a member of an enum
    for kind in (bool, int, float, bytes):
        if isinstance(value, kind):
            return value if type(value) is kind else kind(value)
    if isinstance(value, dict):
        return {_plain(key): _plain(each) for key, each in value.items()}
    for group in (list, tuple, set, frozenset):
        if isinstance(value, group):
            return group(_plain(each) for each in value)
    return value


def _written(value: Any) -> bytes:
    buffer = io.BytesIO()
    _Writer(buffer, 5).dump(value)
    return buffer.getvalue()


def pack(value: Any) -> bytes:
    """Writes a value as bytes.

    Args:
        value: Plain data, at any depth. A NumPy number is written as a plain one.

    Raises:
        NotData: If it holds something else.
    """
    try:
        return _written(value)
    except NotData:
        # Few values need the change, so only one that was refused is read whole
        return _written(_plain(value))


def unpack(data: bytes) -> Any:
    """Reads what `pack` wrote.

    Args:
        data: The bytes.

    Raises:
        NotData: If the bytes name something that is not plain data, or are not whole.
    """
    try:
        return _Reader(io.BytesIO(data)).load()
    except NotData:
        raise
    except Exception as error:
        raise NotData(f"the bytes cannot be read: {error}") from None
