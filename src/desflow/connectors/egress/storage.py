import asyncio
import logging
import posixpath
import queue
import re
import uuid
from collections import Counter
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

import orjson

from desflow.connectors.egress._ahead import WriteAhead
from desflow.connectors.egress._flat_rows import FlatRows, flat_groups
from desflow.connectors.egress.base import (
    BaseEgress,
    drop_reserved_keys,
    fitting,
    group_rows,
    load_arrow,
    require_packages,
    warn_skipped,
    write_error,
    rows_table,
    to_schema,
    widen_schema,
)

logger = logging.getLogger(__name__)


def _generate_chunk_filename(base_path: str) -> str:
    """
    Injects a short UUID into a filepath to create unique batch chunks.

    This ensures that continuous batch writes do not overwrite each other
    and allows for lock-free parallel writing to object storage systems.

    Args:
        base_path (str): The target file path (e.g., 'data/events.parquet').

    Returns:
        str: The chunked file path (e.g., 'data/events_a1b2c3d4.parquet'), always
            with forward slashes, which PyArrow filesystems and `_ensure_folder` expect.
    """
    path_obj = Path(base_path)
    chunk_id = uuid.uuid4().hex[:8]
    stem_path = (path_obj.parent / path_obj.stem).as_posix()
    return f"{stem_path}_{chunk_id}{path_obj.suffix}"


# The `type` values a filesystem mapping can name, and the PyArrow class each builds.
_FILESYSTEM_TYPES = {
    "local": "LocalFileSystem",
    "s3": "S3FileSystem",
    "gcs": "GcsFileSystem",
    "azure": "AzureFileSystem",
}


def _check_filesystem(filesystem: Any) -> None:
    """
    Rejects a filesystem mapping with an unknown `type` before the run starts.

    Args:
        filesystem (Any): The `filesystem` argument of a storage egress.

    Raises:
        ValueError: If a mapping names a type other than `local`, `s3`, `gcs` or `azure`.
    """
    if isinstance(filesystem, Mapping):
        kind = str(filesystem.get("type") or "local").lower()
        if kind not in _FILESYSTEM_TYPES:
            raise ValueError(
                f"Unknown filesystem type '{kind}'; the supported types are "
                f"{', '.join(_FILESYSTEM_TYPES)}"
            )


def _convert_gcs_options(options: dict) -> None:
    """
    Converts the two GCS options a blueprint gives as a string or a number, in place.

    `GcsFileSystem` takes `credential_token_expiration` as a `datetime` and
    `retry_time_limit` as a `timedelta`. A time with an offset is converted to UTC,
    because PyArrow reads the clock fields and ignores the offset; a time without
    one is read as UTC, as PyArrow does. A `timedelta` is left as it is.

    Args:
        options (dict): The constructor arguments of the `GcsFileSystem`.
    """
    expiration = options.get("credential_token_expiration")
    if isinstance(expiration, str):
        expiration = datetime.fromisoformat(expiration)
    if isinstance(expiration, datetime) and expiration.tzinfo is not None:
        expiration = expiration.astimezone(timezone.utc)
    if expiration is not None:
        options["credential_token_expiration"] = expiration
    limit = options.get("retry_time_limit")
    if isinstance(limit, (int, float)) and not isinstance(limit, bool):
        options["retry_time_limit"] = timedelta(seconds=limit)


def _build_filesystem(filesystem: Any, fs: Any) -> Any:
    """
    Returns the PyArrow FileSystem a storage egress writes through.

    Args:
        filesystem (Any): None for the local disk, a PyArrow FileSystem, which is
            returned as it is, or a mapping. A mapping's `type` (`local`, the
            default, `s3`, `gcs` or `azure`) picks the class, and its other keys are
            passed to that class's constructor, so an S3 mapping takes
            `S3FileSystem` arguments such as `endpoint_override`, `access_key`,
            `secret_key`, `region` and `scheme`, a GCS mapping takes
            `GcsFileSystem` arguments such as `anonymous` and `access_token`, and an
            Azure mapping takes `AzureFileSystem` arguments such as `account_name`
            and `account_key`. For `s3` and `gcs`, an `endpoint_override` that
            starts with `http://` or `https://` also sets `scheme`, unless `scheme`
            is given. For `gcs`, an ISO 8601 string `credential_token_expiration` is
            converted to a `datetime`, and a number `retry_time_limit` (seconds) to a
            `timedelta`, so a blueprint can give them. A key whose value is empty
            or null is left out, so a setting that an unset environment variable
            leaves empty takes the class default, and one mapping can serve the local
            disk and any cloud.
        fs (Any): Injected reference to the `pyarrow.fs` module.

    Returns:
        Any: The FileSystem instance.
    """
    if filesystem is None:
        return fs.LocalFileSystem()
    if not isinstance(filesystem, Mapping):
        return filesystem
    _check_filesystem(filesystem)
    options = {
        key: value for key, value in filesystem.items() if value not in (None, "")
    }
    kind = str(options.pop("type", "local")).lower()
    endpoint = options.get("endpoint_override")
    if kind in ("s3", "gcs") and isinstance(endpoint, str) and "://" in endpoint:
        scheme, _, address = endpoint.partition("://")
        options["endpoint_override"] = address
        options.setdefault("scheme", scheme)
    if kind == "gcs":
        _convert_gcs_options(options)
    return getattr(fs, _FILESYSTEM_TYPES[kind])(**options)


def _ensure_folder(filesystem: Any, file_path: str, created: set) -> None:
    """
    Creates the folder that holds `file_path`, once per folder.

    A local disk needs the folder before a file can be written into it. On object
    storage this creates the prefix. If the folder cannot be created the write still goes ahead,
    because object storage accepts a key under a prefix that was never created, and
    a local write then fails with the underlying error.

    Args:
        filesystem (Any): The PyArrow FileSystem written through.
        file_path (str): The file about to be written.
        created (set): The folders already handled by this writer.
    """
    folder = posixpath.dirname(file_path)
    if not folder or folder in created:
        return
    created.add(folder)
    try:
        filesystem.create_dir(folder, recursive=True)
    except OSError as error:
        logger.warning(f"Could not create the folder '{folder}': {error}")


_Groups = Dict[str, Union[FlatRows, List[dict]]]


def _group_by_path(batch: list, sink: Any) -> Tuple[_Groups, Counter]:
    """
    Groups a batch into the rows of each file path.

    Args:
        batch (list): The published records.
        sink (Any): The storage egress, whose path, router and `envelope` it reads.

    Returns:
        Tuple[_Groups, Counter]: The rows per path, and the records skipped by reason,
            for `warn_skipped`. The rows are `FlatRows` unless the batch needs
            `group_rows`, as every batch of a router does.
    """
    skipped: Counter = Counter()
    if sink.path_router is None:
        flat = flat_groups(batch, sink, sink.default_path, "__path__")
        if flat is not None:
            return dict(flat), skipped
    # A file routes by __path__, and writes no other reserved key
    batch = drop_reserved_keys(batch, sink, keep=("__path__",))
    grouped = group_rows(
        batch,
        sink.path_router,
        sink.default_path,
        sink.envelope,
        route_key="__path__",
        require_route=sink.default_path is None and sink.path_router is None,
        skipped=skipped,
    )
    return dict(grouped), skipped


class JsonlStorageEgress(BaseEgress):
    """
    Writes the events of a run to JSONL files, on a disk or in object storage.

    This connector uses PyArrow's Virtual File System (VFS) to write data to local
    disks, S3-compatible storage such as AWS S3 or SeaweedFS, Google Cloud Storage or
    Azure Blob Storage. It writes a uniquely named file for every batch, so no two
    writes go to the same file and a file, once written, is never changed.

    By default, events are appended to the `default_path` as flat rows: each
    event's `value` mapping is unpacked into top-level fields, and telemetry is left
    out. If a `path_router` callable is provided, destination logic is delegated to
    that function, allowing for advanced multiplexing (e.g., splitting logs vs.
    errors) or dynamically dropping specific records by returning `None`. Records
    are then written as the router leaves them.

    An event whose `value` holds `__path__`, a file path such as `packed/orders.jsonl`,
    is written to that path, and the key is removed from the row. This replaces a
    `path_router` for the common case. A `path_router` wins over `__path__`, and a
    record with no `__path__` goes to `default_path`. The folder of each path is
    created. With `envelope=False` on the entry, the row is the event's `value`
    alone.

    Attributes:
        default_path (Optional[str]): The fallback destination path if no router is provided.
        filesystem (Optional[Any]): A PyArrow `FileSystem` instance, or the mapping it
            is built from when the run starts. Defaults to local disk.
        path_router (Optional[Callable]): Optional logic to dynamically route or drop payloads.

    Examples:
        Routing errors to a specific file and dropping meaningless metrics:

        ```python
        def custom_log_router(data: dict) -> str | None:
            # Drop lag metrics
            if data.get("path_id") == "system.simulation.lag_seconds":
                return None

            # Route errors to a separate JSONL file
            if data.get("status") == "error":
                return "data/error_logs.jsonl"

            return "data/standard_logs.jsonl"

        egress = JsonlStorageEgress(path_router=custom_log_router)
        ```
    """

    def __init__(
        self,
        default_path: Optional[str] = None,
        filesystem: Optional[Any] = None,
        path_router: Optional[Callable[[dict], Optional[str]]] = None,
    ):
        """
        Initializes the JsonlStorageEgress with routing and VFS settings.

        Args:
            default_path: The target file path prefix (e.g., "data/logs.jsonl"),
                used when no router is given. Only events are written there, with
                their `value` mapping unpacked into top-level fields.
            filesystem: An instantiated PyArrow FileSystem (e.g., `fs.S3FileSystem()`),
                or a mapping such as `{"type": "s3", "endpoint_override": ...}` that
                is built into one when the run starts. If None, defaults to
                `fs.LocalFileSystem()`. The destination folder is created on the
                first write to it.
            path_router: A function taking a dict payload and returning a string path,
                or None to drop the record.

        Raises:
            ImportError: If pyarrow is not installed (the `parquet` extra).
        """
        require_packages("JsonlStorageEgress", "parquet", "pyarrow")
        _check_filesystem(filesystem)
        self.default_path = default_path
        self.filesystem = filesystem
        self.path_router = path_router
        self._folders: set = set()

    def _load_libraries(self) -> None:
        """Imports `pyarrow.fs`, which `run` reads the file system from."""
        load_arrow("pyarrow.fs", tables=False)

    def _start_run(self) -> None:
        """Forgets the folders the last run made, so a folder removed since is made
        again at the first write to it."""
        self._folders = set()

    async def run(self, egress_queue: queue.Queue) -> None:
        """
        The main execution loop that consumes the egress queue and writes JSONL chunks.

        This loop continuously polls the internal `egress_queue` for data batches.
        When a batch is received, it offloads the synchronous PyArrow file I/O operations
        to a background thread to prevent blocking the asyncio event loop.

        Args:
            egress_queue: A thread-safe queue containing batches of dictionaries
                generated by the environment's EgressMixIn.

        Raises:
            ImportError: If the 'pyarrow' package is not installed.

        Note:
            The loop ends with an `asyncio.CancelledError`. Teardown waits for the
            write under way before it cancels the loop, unless the write takes
            longer than the stall limit.
        """
        try:
            from pyarrow import fs
        except ImportError:
            raise ImportError("pyarrow is required. pip install desflow[parquet]")

        self.filesystem = _build_filesystem(self.filesystem, fs)
        self._start_run()
        ahead = WriteAhead(
            self,
            egress_queue,
            self._prepare_batch,
            self._write_prepared,
            "JSONL Writer",
            "Processed",
            logger,
        )

        try:
            await ahead.run()
        except asyncio.CancelledError:
            # This triggers during env.teardown()
            logger.info(
                f"JsonlStorageEgress shut down requested. "
                f"Successfully wrote {ahead.written} total chunks to storage."
            )

    def _write_batch(self, batch: list) -> int:
        """
        Groups a batch of records by destination path and writes them to chunked files.

        Args:
            batch (list): A list of dictionaries or Pydantic models to be written.

        Returns:
            int: The files written.
        """
        if self.filesystem is None:
            logger.error("Filesystem not initialized. Batch dropped.")
            self.lost_records += len(batch)
            return 0
        return self._write_prepared(self._prepare_batch(batch))

    def _prepare_batch(self, batch: list) -> Tuple[List[tuple], Counter]:
        """
        Encodes a batch of records as the contents of its files.

        Args:
            batch (list): A list of dictionaries or Pydantic models to be written.

        Returns:
            Tuple[List[tuple], Counter]: For each path its rows' number, their lines or
                None, the first error of a record that cannot be encoded or None, and
                the number of those records; and the records skipped, by reason.
        """
        groups, skipped = _group_by_path(batch, self)
        contents: List[tuple] = []
        for target_path, records in groups.items():
            rows = records.rows() if isinstance(records, FlatRows) else records
            # Every line is encoded before a file is opened, so a record that cannot
            # be encoded leaves no empty or partial file
            try:
                lines = b"".join(
                    [
                        orjson.dumps(row, option=orjson.OPT_APPEND_NEWLINE)
                        for row in rows
                    ]
                )
            except Exception:
                contents.append((target_path, *self._encodable(rows)))
            else:
                contents.append((target_path, len(rows), lines, None, 0))
        return contents, skipped

    @staticmethod
    def _encodable(rows: list) -> Tuple[int, Optional[bytes], Optional[str], int]:
        """The number and the lines of the rows that JSON can hold, the first error of
        the others, and how many they are."""
        lines, first = [], None
        for row in rows:
            try:
                lines.append(orjson.dumps(row, option=orjson.OPT_APPEND_NEWLINE))
            except Exception as exc:
                first = first or str(exc)
        return len(lines), b"".join(lines) or None, first, len(rows) - len(lines)

    def _write_prepared(self, prepared: Tuple[List[tuple], Counter]) -> int:
        """
        Writes each path's lines to a file of its own.

        Args:
            prepared (Tuple[List[tuple], Counter]): What `_prepare_batch` returned.

        Returns:
            int: The files written.
        """
        contents, skipped = prepared
        warn_skipped(self, skipped, "__path__")
        written = 0
        for target_path, rows, lines, error, refused in contents:
            chunk_path = None
            if refused:
                logger.error(
                    f"JSONL Writer: could not write {refused} rows to {target_path}: "
                    f"{error}"
                )
                self.lost_records += refused
            if lines is None:
                continue
            else:
                try:
                    # One name for every try, so a file is never written twice
                    chunk_path = _generate_chunk_filename(target_path)
                    self._write_until_done(
                        partial(self._write_file, chunk_path, lines),
                        is_temporary_store_error,
                        f"JSONL Writer: could not write {rows} rows to {target_path}",
                    )
                except Exception as exc:
                    error = str(exc)
                else:
                    written += 1
                    continue
            # One path that cannot be written does not cost the other paths
            logger.error(
                f"JSONL Writer: could not write {rows} rows to {target_path}: {error}"
            )
            _delete_part(self.filesystem, chunk_path)
            self.lost_records += rows
        return written

    def _write_file(self, path: str, lines: bytes) -> None:
        """Writes one file."""
        _ensure_folder(self.filesystem, path, self._folders)
        filesystem: Any = self.filesystem
        with filesystem.open_output_stream(path) as stream:
            stream.write(lines)


# What pyarrow says of an object store that is away or busy. It raises an `OSError` for
# every failure, also for a refused login or a missing bucket
_STORE_AWAY = re.compile(
    r"NETWORK_CONNECTION|SERVICE_UNAVAILABLE|SLOW_DOWN|THROTTLING|INTERNAL_FAILURE"
    r"|REQUEST_TIMEOUT|HTTP status (429|5\d\d)|curlCode|[Tt]imed? ?out"
    r"|UNAVAILABLE|DEADLINE_EXCEEDED|[Cc]onnection (refused|reset|closed)"
    r"|[Cc]ould ?n[o']t connect"
)


def is_temporary_store_error(error: Exception) -> bool:
    """Whether an object store was away or busy, so that a wait can fix the write. A
    full or write-protected disk is not.

    Args:
        error: The error of a write.
    """
    return isinstance(error, ConnectionError) or (
        isinstance(error, OSError)
        and error.errno is None
        and _STORE_AWAY.search(str(error)) is not None
    )


def _delete_part(filesystem: Any, path: Optional[str]) -> None:
    """Deletes a file whose write failed, so no reader finds a part of it."""
    if path is None:
        return
    try:
        filesystem.delete_file(path)
    except Exception:
        pass  # it was not created, or the storage cannot be reached


class ParquetStorageEgress(BaseEgress):
    """
    Columnar Parquet writer for local disks or object storage.

    It writes with `pyarrow` to local disks, S3-compatible object stores (AWS S3,
    SeaweedFS), Google Cloud Storage or Azure Blob Storage.

    Each batch is a file of its own with a unique name, which a query engine such as
    Athena or Databricks reads together as one table. A file's columns come from every row
    of its batch; a column a later batch adds widens the path's schema, and each
    batch is cast to it, so a column keeps its type across chunks.

    Without a `path_router`, events are written to `default_path` as flat rows:
    each event's `value` mapping becomes columns, and telemetry is left out. With a
    router, records are written as the router leaves them.

    An event whose `value` holds `__path__`, a file path such as `orders/orders.parquet`,
    is written to that path, and the key is removed from the row. This replaces a
    `path_router` for the common case. A `path_router` wins over `__path__`, and a
    record with no `__path__` goes to `default_path`. The folder of each path is
    created. With `envelope=False` on the entry, the row is the event's `value`
    alone.

    Attributes:
        default_path (Optional[str]): The fallback destination path.
        filesystem (Optional[Any]): A PyArrow `FileSystem` instance, or the mapping it
            is built from when the run starts. Defaults to local.
        path_router (Optional[Callable]): Optional logic to dynamically route or drop payloads.
        schemas (Dict[str, Any]): Internal registry of inferred PyArrow schemas per file path.

    Examples:
        Splitting simulation events and telemetry into distinct Parquet datasets directly to S3:

        ```python
        from pyarrow import fs

        def datalake_router(data: dict) -> str | None:
            if data.get("stream_type") == "telemetry":
                return "simulation_data/telemetry.parquet"
            return "simulation_data/events.parquet"

        # Connect directly to SeaweedFS or AWS S3
        s3 = fs.S3FileSystem(endpoint_override="127.0.0.1:8333", scheme="http")

        egress = ParquetStorageEgress(
            filesystem=s3,
            path_router=datalake_router
        )
        ```
    """

    def __init__(
        self,
        default_path: Optional[str] = None,
        filesystem: Optional[Any] = None,
        path_router: Optional[Callable[[dict], Optional[str]]] = None,
    ):
        """
        Initializes the ParquetStorageEgress with routing and VFS settings.

        Args:
            default_path: The target file path prefix (e.g., "data/events.parquet"),
                used when no router is given. Only events are written there, with
                their `value` mapping unpacked into columns.
            filesystem: An instantiated PyArrow FileSystem (e.g., `fs.S3FileSystem()`),
                or a mapping such as `{"type": "s3", "endpoint_override": ...}` that
                is built into one when the run starts. If None, defaults to
                `fs.LocalFileSystem()`. The destination folder is created on the
                first write to it.
            path_router: A function taking a dict payload and returning a string path,
                or None to drop the record.

        Raises:
            ImportError: If pyarrow is not installed (the `parquet` extra).
        """
        require_packages("ParquetStorageEgress", "parquet", "pyarrow")
        _check_filesystem(filesystem)
        self.default_path = default_path
        self.filesystem = filesystem
        self.path_router = path_router
        self._folders: set = set()
        self.schemas: Dict[str, Any] = {}
        self._last_schema: Any = None

    def _load_libraries(self) -> None:
        """Imports `pyarrow`, `pyarrow.parquet` and `pyarrow.fs`, and what `pyarrow`
        loads on its first table."""
        load_arrow("pyarrow.parquet", "pyarrow.fs")

    def _start_run(self) -> None:
        """Forgets the folders and the schemas of the last run, so a folder removed
        since is made again and the files of a run have the types its own batches give."""
        self._folders = set()
        self.schemas = {}

    async def run(self, egress_queue: queue.Queue) -> None:
        """
        The main execution loop that consumes the egress queue and writes Parquet chunks.

        This loop continuously polls the internal `egress_queue` for data batches.
        When a batch is received, it offloads the synchronous PyArrow table conversion
        and file I/O operations to a background thread to prevent blocking the asyncio loop.

        Args:
            egress_queue: A thread-safe queue containing batches of dictionaries
                generated by the environment's EgressMixIn.

        Raises:
            ImportError: If the 'pyarrow' package is not installed.

        Note:
            The loop ends with an `asyncio.CancelledError`. Teardown waits for the
            write under way before it cancels the loop, unless the write takes
            longer than the stall limit.
        """
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
            from pyarrow import fs
        except ImportError:
            raise ImportError("pyarrow is required. pip install desflow[parquet]")

        self.filesystem = _build_filesystem(self.filesystem, fs)
        self._start_run()
        ahead = WriteAhead(
            self,
            egress_queue,
            self._prepare_batch,
            lambda prepared: self._write_prepared(prepared, pa, pq),
            "Parquet Writer",
            "Processed",
            logger,
        )

        try:
            await ahead.run()
        except asyncio.CancelledError:
            # This triggers during env.teardown()
            logger.info(
                f"ParquetStorageEgress shut down requested. "
                f"Successfully wrote {ahead.written} total chunks to storage."
            )

    def _write_batch(self, batch: list, pa: Any, pq: Any) -> int:
        """
        Groups a batch of records, enforces strict schema typing, and writes Parquet chunks.

        Each batch's columns come from all its rows. The schema of a path is kept
        from one batch to the next and widened by any column a later batch adds, and
        each batch is cast to it, so an integer that arrives where a float was
        written stays a float. A batch that cannot be written is logged at ERROR and
        skipped, and the sink goes on.

        Args:
            batch (list): A list of dictionaries or Pydantic models to be written.
            pa (Any): Injected reference to the `pyarrow` module.
            pq (Any): Injected reference to the `pyarrow.parquet` module.

        Returns:
            int: The files written.
        """
        return self._write_prepared(self._prepare_batch(batch), pa, pq)

    def _prepare_batch(self, batch: list) -> Tuple[_Groups, Counter]:
        """
        Groups a batch of records by path, as columns where it can.

        Args:
            batch (list): A list of dictionaries or Pydantic models to be written.

        Returns:
            Tuple[_Groups, Counter]: The rows per path, and the records skipped, by
                reason.
        """
        groups, skipped = _group_by_path(batch, self)
        for records in groups.values():
            if isinstance(records, FlatRows):
                records.keep_columns()
        return groups, skipped

    def _write_prepared(
        self, prepared: Tuple[_Groups, Counter], pa: Any, pq: Any
    ) -> int:
        """
        Writes each path's rows to a file of its own, cast to the schema of the path.

        Args:
            prepared (Tuple[_Groups, Counter]): What `_prepare_batch` returned.
            pa (Any): Injected reference to the `pyarrow` module.
            pq (Any): Injected reference to the `pyarrow.parquet` module.

        Returns:
            int: The files written.
        """
        groups, skipped = prepared
        warn_skipped(self, skipped, "__path__")
        written = 0
        for target_path, records in groups.items():
            chunk_path = None
            if not self.filesystem:
                continue
            try:
                try:
                    table = self._as_table(target_path, records, pa)
                except Exception as exc:
                    records = self._without_misfits(target_path, records, exc, pa)
                    table = self._as_table(target_path, records, pa)
                schema = table.schema
                chunk_path = _generate_chunk_filename(target_path)
                self._write_until_done(
                    partial(self._write_file, chunk_path, table, pq),
                    is_temporary_store_error,
                    f"Parquet Writer: could not write {len(records)} rows to "
                    f"{target_path}",
                )
            except Exception as exc:
                # One batch that cannot be written does not stop the sink
                rows = records.rows() if isinstance(records, FlatRows) else records
                logger.error(
                    f"Parquet Writer: could not write {len(records)} rows to "
                    f"{target_path}: {write_error(exc, rows, self.schemas.get(target_path))}"
                )
                _delete_part(self.filesystem, chunk_path)
                self.lost_records += len(records)
                continue
            # A path for each entity would keep a schema of its own each
            if self._last_schema is not None and schema.equals(
                self._last_schema, check_metadata=True
            ):
                schema = self._last_schema
            self.schemas[target_path] = self._last_schema = schema
            written += 1
        return written

    def _as_table(
        self, target_path: str, records: Union[FlatRows, List[dict]], pa: Any
    ) -> Any:
        """The Arrow table of a path's rows, with every column its files had so far."""
        if isinstance(records, FlatRows):
            table = records.table(pa)
        else:
            table = rows_table(records, pa)
        schema = self.schemas.get(target_path)
        if schema is not None and set(table.column_names) == set(schema.names):
            table = table.select(schema.names)
        if table.schema != schema:
            # A column a later batch adds widens the schema; earlier files lack it, so
            # a reader that unifies them reads it as null
            table = to_schema(table, widen_schema(schema, table.schema, pa), pa)
        return table

    def _without_misfits(
        self,
        target_path: str,
        records: Union[FlatRows, List[dict]],
        error: Exception,
        pa: Any,
    ) -> List[dict]:
        """The rows without those whose values do not fit, which are counted as lost.

        Raises:
            Exception: `error`, when no row can be written.
        """
        rows = records.rows() if isinstance(records, FlatRows) else records
        good = fitting(rows, lambda some: self._as_table(target_path, some, pa))
        if not good or len(good) == len(rows):
            raise error
        logger.error(
            f"Parquet Writer: could not write {len(rows) - len(good)} rows to "
            f"{target_path}: {write_error(error, rows, self.schemas.get(target_path))}"
        )
        self.lost_records += len(rows) - len(good)
        return good

    def _write_file(self, path: str, table: Any, pq: Any) -> None:
        """Writes one file."""
        _ensure_folder(self.filesystem, path, self._folders)
        pq.write_table(table, path, filesystem=self.filesystem)
