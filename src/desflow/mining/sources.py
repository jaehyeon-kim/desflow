"""Opens a log that is not a file of this computer: one in cloud storage, or the rows that
a YAML file describes, of PostgreSQL, Iceberg or Kafka.

A file in cloud storage is copied into a temporary folder, so every kind of log is read
there as it is here. The errors name the source as it was given, and hold none of the
values that stand for a `${NAME}`.
"""

import contextlib
import os
import re
import shutil
import tempfile
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Any, Dict, Iterator, List, Mapping, Optional, Set, Tuple, Union
from urllib.parse import parse_qsl, quote, unquote, urlsplit

from desflow.blueprint.loader import SourceMap, read_document
from desflow.connectors._checks import plain_number

# A row's place in its source, for messages, and its columns
Row = Tuple[str, Dict[str, Any]]

_URLS = ("s3://", "gs://", "gcs://", "abfs://", "abfss://")
_DESCRIPTIONS = (".yaml", ".yml")
_FOLDER_FILES = (".parquet", ".jsonl")
# The keys of each kind of source: those that it needs, and the others that it takes
_KEYS: Dict[str, Tuple[Set[str], Set[str]]] = {
    "Storage": ({"path"}, {"filesystem"}),
    "Postgres": ({"dsn", "query"}, set()),
    "Iceberg": ({"table", "catalog"}, {"filter"}),
    "Kafka": (
        {"topic", "bootstrap_servers"},
        {"deserializer", "ssl", "sasl_oauth_token_provider", "config"},
    ),
}
_COLUMNS = ("case", "activity", "start", "end", "enabled", "resource")
_SECRET = re.compile(r"password|passwd|secret|token|credential|access.?key|auth", re.I)
_DSN_PASSWORD = re.compile(r"://[^:/@]*:(.*)@|password\s*=\s*('[^']*'|\S+)")


@dataclass(frozen=True)
class Opened:
    """A log that can be read.

    Attributes:
        path: Its file or folder on this computer. The file that describes it, when it
            has `rows`.
        rows: The rows, when it is no file.
        columns: The names of the columns that the description gives.
        nulls: Whether a row of `rows` can leave a column out.
    """

    path: Path
    rows: Optional[List[Row]] = None
    columns: Dict[str, str] = field(default_factory=dict)
    nulls: bool = False


def is_url(log: Union[str, Path]) -> bool:
    """Whether a log is a path in cloud storage.

    Args:
        log: The log, as it was given.
    """
    return str(log).lower().startswith(_URLS)


def is_described(log: Union[str, Path]) -> bool:
    """Whether a log is a YAML file that describes where its rows are.

    Args:
        log: The log, as it was given.
    """
    return not is_url(log) and str(log).lower().endswith(_DESCRIPTIONS)


def file_name(log: Union[str, Path]) -> str:
    """The name of a log's file, without the options of a URL.

    Args:
        log: The log, as it was given.
    """
    if is_url(log):
        return PurePosixPath(urlsplit(_quoted(str(log))).path).name or "log"
    return Path(log).name


def stored_name(log: Union[str, Path]) -> str:
    """The name of the file that holds a log. For a description of a file in storage, it
    is the name of that file.

    Args:
        log: The log, as it was given.

    Raises:
        ValueError: If the description cannot be read.
    """
    if not is_described(log):
        return file_name(log)
    hidden = _Hidden()
    try:
        content, _ = read_document(Path(log), variables=_Variables(hidden))
    except (ValueError, OSError) as error:
        raise ValueError(hidden.clean(str(error))) from None
    if content.get("type") == "Storage" and content.get("path"):
        return file_name(str(content["path"]))
    return file_name(log)


def _quoted(url: str) -> str:
    """A URL whose keys can be told from its bucket. The secret key of AWS can hold a /,
    which ends the bucket when it is not written as %2F."""
    scheme, _, rest = url.partition("://")
    address, mark, options = rest.partition("?")
    bucket = address.partition("/")[0]
    # A bucket has no colon, so this is the name of a key and the start of its secret
    if "@" in bucket or ":" not in bucket or "@" not in address:
        return url
    keys, _, place = address.rpartition("@")
    name, _, secret = keys.partition(":")
    return f"{scheme}://{name}:{quote(secret, safe='%')}@{place}{mark}{options}"


def plain_value(value: Any) -> Any:
    """A value of a column as a field of a record can hold it: a decimal as a number, an
    interval in seconds, and a type that JSON and YAML do not have as text.

    Args:
        value: The value.
    """
    if value is None or isinstance(value, (bool, int, float, str, datetime, date)):
        return value
    if isinstance(value, Decimal):
        return plain_number(value)
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, time):
        return value.isoformat()
    if isinstance(value, bytes):
        try:
            return value.decode()
        except UnicodeDecodeError:
            return value.hex()
    if isinstance(value, Mapping):
        return {str(key): plain_value(each) for key, each in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain_value(each) for each in value]
    return str(value)


@contextlib.contextmanager
def opened(log: Union[str, Path]) -> Iterator[Opened]:
    """
    Makes a log readable for the time of the block.

    An error that is raised in the block names the source in place of the temporary copy.

    Args:
        log: A file or a folder, a path in cloud storage, or a YAML file that describes a
            source.

    Yields:
        Opened: The log.

    Raises:
        ValueError: If the source cannot be read, or its description is wrong.
        ImportError: If the extra that reads it is not installed.
    """
    if not is_url(log) and not is_described(log):
        yield Opened(Path(log))
        return
    hidden = _Hidden()
    with tempfile.TemporaryDirectory(prefix="desflow-log-") as folder:
        try:
            if is_url(log):
                yield Opened(_from_url(str(log), Path(folder), hidden))
            else:
                yield _described(Path(log), Path(folder), hidden)
        except (ValueError, OSError) as error:
            raise ValueError(hidden.clean(str(error))) from None


class _Hidden:
    """What a message does not show, and what it shows in its place."""

    def __init__(self) -> None:
        self._shown: Dict[str, str] = {}

    def secret(self, value: Any) -> None:
        """Hides a value, and what it is once it is decoded from a URL."""
        for text in (str(value), unquote(str(value))):
            if text:
                self._shown.setdefault(text, "***")

    def rename(self, given: str, shown: str) -> None:
        self._shown[given] = shown

    def clean(self, text: str) -> str:
        if not self._shown:
            return text
        # In one pass, so that nothing is replaced in what was put in. The longest comes
        # first, because one value can be a part of another
        longest = sorted(self._shown, key=len, reverse=True)
        return re.sub(
            "|".join(map(re.escape, longest)), lambda at: self._shown[at[0]], text
        )


class _Variables(Mapping[str, str]):
    """The environment, which hides each value that a description takes from it."""

    def __init__(self, hidden: _Hidden):
        self._hidden = hidden

    def __getitem__(self, name: str) -> str:
        value = os.environ[name]
        self._hidden.secret(value)
        return value

    def __contains__(self, name: object) -> bool:
        return name in os.environ

    def __iter__(self) -> Iterator[str]:
        return iter(os.environ)

    def __len__(self) -> int:
        return len(os.environ)


def _from_url(url: str, folder: Path, hidden: _Hidden) -> Path:
    fs = _filesystems()
    given, url = url, _quoted(url)
    parts = urlsplit(url)
    user, at, host = parts.netloc.rpartition("@")
    name, colon, password = user.partition(":")
    if colon:
        hidden.secret(name)
        hidden.secret(password)
        at = user = ""
    for key, value in parse_qsl(parts.query):
        if _SECRET.search(key):
            hidden.secret(value)
    shown = f"{parts.scheme}://{user}{at}{host}{parts.path}"
    hidden.rename(url, shown)
    hidden.rename(given, shown)
    try:
        store, path = fs.FileSystem.from_uri(url)
        return _copied(store, path, folder, shown, hidden)
    except (OSError, NotImplementedError, _arrow_error()) as error:
        raise ValueError(f"{shown} could not be read: {error}") from None


def _arrow_error() -> type[Exception]:
    from pyarrow import ArrowException

    return ArrowException


def _filesystems() -> Any:
    from desflow.connectors.egress.base import require_packages

    require_packages("a log in cloud storage", "parquet", "pyarrow")
    from pyarrow import fs

    return fs


def _copied(store: Any, path: str, folder: Path, shown: str, hidden: _Hidden) -> Path:
    """Copies a file, or the files of a folder that a run writes, and gives the copy."""
    fs = _filesystems()
    path = path.rstrip("/")
    found = store.get_file_info(path)
    target = folder / _copy_name(PurePosixPath(path).name or "log")
    hidden.rename(str(target), shown)
    # PyArrow writes the path with / on Windows too
    hidden.rename(target.as_posix(), shown)
    if found.type == fs.FileType.NotFound:
        raise ValueError(f"there is no file or folder {shown}")
    if found.type != fs.FileType.Directory:
        _copy(store, path, target)
        return target
    target.mkdir()
    for each in store.get_file_info(fs.FileSelector(path)):
        if each.is_file and each.base_name.lower().endswith(_FOLDER_FILES):
            _copy(store, each.path, target / _copy_name(each.base_name))
    return target


def _copy_name(name: str) -> str:
    """The name of a copy. On Windows, a name with a drive or a \\ is a path of its own,
    so the copy would be written there, and over the log if it is the log's own path."""
    return re.sub(r"[\\:]", "_", name)


def _copy(store: Any, path: str, target: Path) -> None:
    # Without `compression=None`, PyArrow unpacks a .gz file, which the XES reader does
    with (
        store.open_input_stream(path, compression=None) as source,
        target.open("wb") as out,
    ):
        shutil.copyfileobj(source, out)


def _described(path: Path, folder: Path, hidden: _Hidden) -> Opened:
    content, source = read_document(path, variables=_Variables(hidden))
    _hide_secrets(content, hidden)
    kind = content.pop("type", None)
    if not isinstance(kind, str) or kind not in _KEYS:
        raise source.error(
            ("type",),
            f"a file that describes a log has a type, which is one of "
            f"{', '.join(_KEYS)}",
        )
    columns = _columns(content.pop("columns", None), source)
    needed, others = _KEYS[kind]
    for key in content:
        if key not in needed | others:
            raise source.error(
                (key,),
                f"{kind} takes no {key}; its keys are "
                f"{', '.join(sorted(needed | others))} and columns",
            )
    for key in sorted(needed):
        if not content.get(key):
            raise source.error((), f"{kind} needs {key}")
    if kind == "Storage":
        return Opened(_stored(content, path, folder, hidden), columns=columns)
    try:
        rows = _READERS[kind](content, source)
    except ValueError as error:
        raise ValueError(f"{path}: {error}") from None
    return Opened(path, rows, columns, nulls=kind == "Kafka")


def _hide_secrets(content: Any, hidden: _Hidden) -> None:
    """Hides what a description holds in the text itself, under a key that says so."""
    if isinstance(content, Mapping):
        for key, value in content.items():
            if key == "dsn" and isinstance(value, str):
                hidden.secret(value)
                for found in _DSN_PASSWORD.finditer(value):
                    hidden.secret((found[1] or found[2] or "").strip("'"))
            elif isinstance(value, (Mapping, list)):
                _hide_secrets(value, hidden)
                if isinstance(value, list) and _SECRET.search(str(key)):
                    for each in value:
                        hidden.secret(each)
            elif value is not None and _SECRET.search(str(key)):
                hidden.secret(value)
    elif isinstance(content, list):
        for each in content:
            _hide_secrets(each, hidden)


def _columns(given: Any, source: SourceMap) -> Dict[str, str]:
    if given is None:
        return {}
    if not isinstance(given, Mapping) or not all(
        name in _COLUMNS and isinstance(column, str) for name, column in given.items()
    ):
        raise source.error(
            ("columns",),
            f"columns gives the name of a column for each of {', '.join(_COLUMNS)} that "
            "has another one",
        )
    return dict(given)


def _stored(
    content: Mapping[str, Any], path: Path, folder: Path, hidden: _Hidden
) -> Path:
    from desflow.connectors.egress.storage import _build_filesystem

    given, filesystem = str(content["path"]), content.get("filesystem")
    if filesystem is None:
        if not is_url(given):
            raise ValueError(
                f"{path}: path is a URL such as s3://bucket/orders.csv, or filesystem "
                "says where it is"
            )
        return _from_url(given, folder, hidden)
    fs = _filesystems()
    if is_url(given):
        given = given.partition("://")[2]
    elif isinstance(filesystem, Mapping) and filesystem.get("type") in (None, "local"):
        given = (path.resolve().parent / given).as_posix()
    try:
        store = _build_filesystem(filesystem, fs)
        return _copied(store, given, folder, given, hidden)
    except (OSError, TypeError, _arrow_error()) as error:
        raise ValueError(f"{path}: {given} could not be read: {error}") from None


def _postgres(content: Mapping[str, Any], source: SourceMap) -> List[Row]:
    from desflow.core.replay import read_query_rows

    rows = read_query_rows(str(content["query"]), str(content["dsn"]))
    return [
        (f"row {number}", {name: _finite(value) for name, value in row.items()})
        for number, row in enumerate(rows, start=1)
    ]


def _finite(value: Any) -> Any:
    # What asyncpg makes of the times infinity and -infinity
    if value in (datetime.max, date.max):
        return "infinity"
    if value in (datetime.min, date.min):
        return "-infinity"
    return plain_value(value)


def _iceberg(content: Mapping[str, Any], source: SourceMap) -> List[Row]:
    from desflow.connectors.egress.base import require_packages

    require_packages("a log in Iceberg", "iceberg", "pyiceberg", "pyarrow")
    from desflow.connectors._iceberg_log import read_table

    if not isinstance(content["catalog"], Mapping):
        raise ValueError("catalog is a mapping of PyIceberg's catalog properties")
    rows = read_table(str(content["table"]), content["catalog"], content.get("filter"))
    return [
        (f"row {number}", {name: plain_value(value) for name, value in row.items()})
        for number, row in enumerate(rows, start=1)
    ]


def _kafka(content: Mapping[str, Any], source: SourceMap) -> List[Row]:
    from desflow.blueprint.build import _files_beside
    from desflow.connectors.egress.base import require_packages

    require_packages("a log in Kafka", "kafka", "aiokafka")
    from desflow.connectors._kafka_log import read_topic

    settings = dict(content)
    # The files of a certificate or a descriptor are beside the description
    beside = _files_beside(
        {"serializer": settings.get("deserializer"), "ssl": settings.get("ssl")}, source
    )
    settings["deserializer"], settings["ssl"] = beside["serializer"], beside["ssl"]
    if not isinstance(settings.get("config") or {}, Mapping):
        raise ValueError("config is a mapping of settings of aiokafka's consumer")
    rows = []
    for message in read_topic(**settings):
        if not isinstance(message.value, dict):
            raise ValueError(f"{message.place} is not a JSON object")
        rows.append((message.place, message.value))
    return rows


_READERS = {"Postgres": _postgres, "Iceberg": _iceberg, "Kafka": _kafka}
