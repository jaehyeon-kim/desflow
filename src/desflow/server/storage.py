"""The storage folder: the simulations, their versions and what each run left.

Every function blocks, so the server calls them in threads.
"""

import hashlib
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

from desflow.server.config import Settings
from desflow.server.domain import ignored_file
from desflow.server.errors import ConfigError

SIMS, VERSIONS, RUNS = "sims", "versions", "runs"
_CHUNK = 1024 * 1024
# The most bytes that are read for the last lines of a file
_MOST_TAIL = 16 * 1024 * 1024


@dataclass(frozen=True)
class FileState:
    """What a listing says of a file, which changes when its content does.

    Attributes:
        size: Its size in bytes.
        mtime_ns: When it was last changed, in nanoseconds.
    """

    size: int
    mtime_ns: Optional[int]


def version_of(files: Mapping[str, str]) -> str:
    """The version of a folder: the first 16 hex characters of the SHA-256 of its
    sorted `<path> <sha256>` lines.

    Args:
        files: The SHA-256 of each file, by its path below the folder.
    """
    lines = "\n".join(f"{path} {digest}" for path, digest in sorted(files.items()))
    return hashlib.sha256(lines.encode()).hexdigest()[:16]


def digests(files: Mapping[str, bytes]) -> Dict[str, str]:
    """The SHA-256 of each file.

    Args:
        files: The files' contents by path.
    """
    return {path: hashlib.sha256(data).hexdigest() for path, data in files.items()}


def open_storage(settings: Settings) -> "Storage":
    """The storage folder, or an error whose message holds none of its keys.

    Args:
        settings: The server's settings.

    Raises:
        ConfigError: If the folder cannot be opened.
    """
    try:
        return Storage(settings)
    except (OSError, ValueError) as exc:
        raise ConfigError(
            settings.without_keys(
                f"the storage folder {settings.storage_uri} cannot be opened: {exc}"
            )
        ) from None


class Storage:
    """The folder `DESFLOW_STORAGE_URI` names, local or S3.

    Args:
        settings: The server's settings.

    Raises:
        OSError: If the folder cannot be reached.
        ValueError: If the URI is not one pyarrow can open.
    """

    def __init__(self, settings: Settings):
        from pyarrow import fs

        self._fs: Any = fs.SubTreeFileSystem(*reversed(_open(settings)))
        self._kinds = fs.FileType
        self._selector = fs.FileSelector
        self._fs.create_dir(SIMS, recursive=True)

    def check(self) -> None:
        """Raises an `OSError` when the folder cannot be reached."""
        self._fs.get_file_info(self._selector(SIMS, allow_not_found=False))

    def list(self, folder: str) -> Dict[str, FileState]:
        """The files below a folder, by their path below it, without the files no
        version holds; empty when the folder is missing.

        Args:
            folder: The folder's key.
        """
        found = self._fs.get_file_info(
            self._selector(folder, recursive=True, allow_not_found=True)
        )
        start = len(folder) + 1
        return {
            info.path[start:]: FileState(info.size, info.mtime_ns)
            for info in found
            if info.type == self._kinds.File and not ignored_file(info.path[start:])
        }

    def read(self, key: str) -> Optional[bytes]:
        """A file's content, or None when there is no such file.

        Args:
            key: The file's key.
        """
        if self._fs.get_file_info(key).type != self._kinds.File:
            return None
        with self._fs.open_input_stream(key) as stream:
            return stream.read()

    def has(self, key: str) -> bool:
        """Whether a file has this key.

        Args:
            key: The key.
        """
        return self._fs.get_file_info(key).type == self._kinds.File

    def last_lines(self, key: str, count: int) -> List[str]:
        """The last lines of a text file, or none when it is missing.

        Args:
            key: The file's key.
            count: How many lines at most.
        """
        info = self._fs.get_file_info(key)
        if info.type != self._kinds.File:
            return []
        with self._fs.open_input_file(key) as stream:
            return read_tail(stream, info.size, count)

    def write(self, key: str, data: bytes) -> None:
        """Writes a file so that a reader sees its old content or its new one, never
        half of it.

        Args:
            key: The file's key.
            data: Its content.
        """
        folder, _, name = key.rpartition("/")
        self._fs.create_dir(folder, recursive=True)
        # A name that starts with a dot is left out of every listing
        partial = f"{folder}/.{name}.partial"
        with self._fs.open_output_stream(partial) as stream:
            stream.write(data)
        self._fs.move(partial, key)

    def upload(self, source: Path, key: str) -> None:
        """Copies a local file, one part at a time.

        Args:
            source: The local file.
            key: The key it gets.
        """
        self._fs.create_dir(key.rpartition("/")[0], recursive=True)
        with open(source, "rb") as data, self._fs.open_output_stream(key) as stream:
            shutil.copyfileobj(data, stream, _CHUNK)

    def delete_file(self, key: str) -> None:
        """Deletes a file.

        Args:
            key: The file's key.
        """
        self._fs.delete_file(key)

    def is_folder(self, key: str) -> bool:
        """Whether a folder has this key.

        Args:
            key: The key.
        """
        return self._fs.get_file_info(key).type == self._kinds.Directory

    def delete_folder(self, key: str) -> None:
        """Deletes a folder and what it holds; a missing one counts as deleted.

        Args:
            key: The folder's key.
        """
        try:
            self._fs.delete_dir(key)
        except FileNotFoundError:
            pass

    def folders(self, key: str) -> List[str]:
        """The names of the folders directly in a folder.

        Args:
            key: The folder's key.
        """
        found = self._fs.get_file_info(self._selector(key, allow_not_found=True))
        return sorted(i.base_name for i in found if i.type == self._kinds.Directory)

    def size(self, key: str) -> int:
        """The bytes of every file in a folder, or 0 when it is missing.

        Args:
            key: The folder's key.
        """
        found = self._fs.get_file_info(
            self._selector(key, recursive=True, allow_not_found=True)
        )
        return sum(i.size for i in found if i.type == self._kinds.File)

    def read_folder(self, key: str) -> Dict[str, bytes]:
        """The content of every file `list` names.

        Args:
            key: The folder's key.
        """
        found = {path: self.read(f"{key}/{path}") for path in self.list(key)}
        return {path: data for path, data in found.items() if data is not None}

    def fill_cache(
        self, name: str, version: str, files: Mapping[str, str], to: Path
    ) -> None:
        """Makes the local copy of a version, unless it is there already.

        Args:
            name: The simulation.
            version: Its version.
            files: The SHA-256 of each of its files.
            to: The folder of the local copy.

        Raises:
            OSError: If the storage does not hold the version as it was recorded.
        """
        if to.is_dir():
            return
        content = self.read_folder(f"{VERSIONS}/{name}/{version}")
        if digests(content) != dict(files):
            raise OSError(
                f"the storage no longer holds version {version} of {name} as it was "
                f"recorded"
            )
        write_folder(to, content)


def read_tail(stream: Any, size: int, count: int) -> List[str]:
    """The last lines of an open file of text.

    Args:
        stream: The file, open for reading bytes.
        size: Its size.
        count: How many lines at most.
    """
    # Enough for that many lines of any usual length, up to what fits in memory
    stream.seek(max(0, size - min(max(65_536, count * 400), _MOST_TAIL)))
    return stream.read().decode("utf-8", "replace").splitlines()[-count:]


def write_folder(to: Path, files: Mapping[str, bytes]) -> None:
    """Writes files into a new local folder, which appears only once it is complete.

    Args:
        to: The folder.
        files: The files' contents by path.
    """
    to.parent.mkdir(parents=True, exist_ok=True)
    partial = Path(tempfile.mkdtemp(prefix=f".{to.name}-", dir=to.parent))
    try:
        for path, data in files.items():
            target = partial / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        partial.rename(to)
    except OSError:
        shutil.rmtree(partial, ignore_errors=True)
        # Another run of the same version may have finished the folder first
        if not to.is_dir():
            raise


def _open(settings: Settings) -> Tuple[Any, str]:
    """The filesystem of the storage URI and the folder in it."""
    from pyarrow import fs

    uri = settings.storage_uri
    if settings.storage_key is None:
        return fs.FileSystem.from_uri(uri)
    parts = urlsplit(uri)
    if parts.scheme != "s3":
        raise ValueError(
            "DESFLOW_STORAGE_ACCESS_KEY_ID applies to an s3:// storage URI only"
        )
    switches = {"true": True, "false": False}
    options: Dict[str, Any] = {
        name: switches.get(values[-1].lower(), values[-1])
        for name, values in parse_qs(parts.query).items()
    }
    try:
        system = fs.S3FileSystem(
            access_key=settings.storage_key,
            secret_key=settings.storage_secret,
            **options,
        )
    except TypeError as exc:  # an option it does not have, or of another type
        raise ValueError(str(exc)) from None
    return system, f"{parts.netloc}{parts.path}".rstrip("/")
