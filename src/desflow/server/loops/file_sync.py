"""Reads the simulations from the storage folder, records their versions and has each
new version inspected."""

import asyncio
import logging
import multiprocessing
import multiprocessing.connection
import os
import shutil
import tempfile
from collections import defaultdict
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Set, Tuple, Union

from desflow.server import child, domain, repositories
from desflow.server.child import protocol
from desflow.server.config import Settings, child_environment
from desflow.server.db import Database, patient, reason_of, utc_now
from desflow.server.errors import Conflict, Invalid
from desflow.server.hiding import MASK
from desflow.server.kept_secrets import SecretError, Secrets
from desflow.server.locks import take_lock
from desflow.server.storage import (
    SIMS,
    VERSIONS,
    FileState,
    Storage,
    digests,
    version_of,
    write_folder,
)

logger = logging.getLogger(__name__)

SYNC_EVERY = 15.0
INSPECT_LIMIT = 60.0
_INSPECT_FOLDER = "inspect-"
_AT_ONCE = 2

Listing = Dict[str, FileState]


def _is_not_entry(path: str) -> bool:
    return path not in domain.ENTRY_FILES


class FileSync:
    """The simulations in the storage folder.

    Args:
        settings: The server's settings.
        database: Its database.
        storage: Its storage folder.
        secrets: The secrets of the simulations.
    """

    def __init__(
        self,
        settings: Settings,
        database: Database,
        storage: Storage,
        secrets: Secrets,
    ):
        self._settings = settings
        self._database = database
        self._storage = storage
        self._secrets = secrets
        # The folders that are not a simulation, and those that cannot be read
        self._refused: Dict[str, str] = {}
        self._unreadable: Dict[str, str] = {}
        # What each folder held at the last look, and when it was last recorded
        self._seen: Dict[str, Listing] = {}
        self._recorded: Dict[str, Listing] = {}
        self._locks: Dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._inspecting: Set[Tuple[str, str]] = set()
        # Those that a secret was saved for while they were read
        self._read_again: Set[Tuple[str, str]] = set()
        self._tasks: Set["asyncio.Task[None]"] = set()
        self._room = asyncio.Semaphore(_AT_ONCE)
        self._closing = False
        self._processes: Set[Any] = set()

    @property
    def rejected(self) -> Dict[str, str]:
        """The folders that are not used, with the reason."""
        return {**self._refused, **self._unreadable}

    async def start(self) -> None:
        """Reads the folder a first time, and inspects again what an earlier server
        left unfinished or could not load."""
        await asyncio.to_thread(self._delete_left_folders)
        await self.sync()
        await self.sync()
        async with self._database.read() as connection:
            rows = await repositories.versions_to_inspect(connection)
            old = await repositories.graphs_without_services(connection)
        for row in rows:
            self._inspect_later(row["simulation"], row["version"])
        for row in old:
            self._inspect_later(row["simulation"], row["version"], keep=True)

    async def close(self) -> None:
        """Ends the inspections that are running."""
        self._closing = True
        for task in list(self._tasks):
            task.cancel()
        # Cancelling a task does not end the thread that waits for its process
        for process in list(self._processes):
            child.kill(process)
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def sync(self) -> None:
        """Compares the folder with what is recorded. A change is taken once two looks
        in a row show the same files, so a copy that is half done is not recorded."""
        folders, unreadable = await asyncio.to_thread(self._look)
        before, self._seen = self._seen, dict(folders)
        self._refuse(folders)
        for name, files in folders.items():
            if name in self._refused or self._recorded.get(name) == files:
                continue
            if before.get(name) != files:
                if name in self._unreadable:
                    unreadable[name] = self._unreadable[name]
                continue
            async with self._locks[name]:
                # An upload may have replaced the folder since the look
                key = f"{SIMS}/{name}"
                try:
                    if await asyncio.to_thread(self._storage.list, key) == files:
                        content = await asyncio.to_thread(
                            self._storage.read_folder, key
                        )
                        await self._record(name, content)
                        self._recorded[name] = files
                except (OSError, Invalid) as exc:
                    unreadable[name] = f"it cannot be read: {exc}"
        for name, error in unreadable.items():
            if self._unreadable.get(name) != error:
                logger.warning("The folder sims/%s is not used: %s", name, error)
        self._unreadable = unreadable
        async with self._database.read() as connection:
            known = await repositories.live_simulations(connection)
        for name in known:
            if name in folders or name in before or name in unreadable:
                continue
            async with self._locks[name]:
                # An upload may have made the folder since the look
                key = f"{SIMS}/{name}"
                if not await asyncio.to_thread(self._storage.list, key):
                    # The storage itself can be away for a while, so the schedules
                    # stay on and wait for the folder
                    await self._removed(name, disable=False)
                    logger.warning(
                        "The folder %s is gone, so the simulation leaves the list and "
                        "its schedules start nothing until the folder is back",
                        key,
                    )

    def _look(self) -> Tuple[Dict[str, Listing], Dict[str, str]]:
        """The files of each folder, and the folders that cannot be listed."""
        folders: Dict[str, Listing] = defaultdict(dict)
        unreadable: Dict[str, str] = {}
        try:
            for path, state in self._storage.list(SIMS).items():
                name, slash, rest = path.partition("/")
                if slash:
                    folders[name][rest] = state
        except OSError:
            # One folder is enough for that, so each is listed by itself
            folders.clear()
            for name in self._storage.folders(SIMS):
                try:
                    found = self._storage.list(f"{SIMS}/{name}")
                except OSError as exc:
                    unreadable[name] = f"it cannot be read: {exc}"
                    continue
                if found:
                    folders[name] = found
        return folders, unreadable

    def _refuse(self, folders: Mapping[str, Listing]) -> None:
        """Works out which folders are not a simulation, and logs each new one."""
        refused = {}
        for name, files in folders.items():
            try:
                domain.check_name(name)
                domain.entry_file(files)
            except Invalid as exc:
                refused[name] = str(exc)
                if self._refused.get(name) != str(exc):
                    logger.warning("The folder sims/%s is not used: %s", name, exc)
        self._refused = refused

    async def upload(self, name: str, files: Mapping[str, bytes]) -> str:
        """Replaces a simulation's folder and records its version.

        Args:
            name: The simulation, whose name has been checked.
            files: The files' contents by path, which have been checked.

        Returns:
            str: The version.
        """
        async with self._locks[name]:
            return await self._put(name, files)

    async def create(
        self,
        name: str,
        files: Mapping[str, bytes],
        check: Callable[[Dict[str, Any]], None],
    ) -> str:
        """Adds a simulation that can be read, and never replaces one.

        Args:
            name: The new simulation, whose name has been checked.
            files: The files' contents by path, which have been checked.
            check: Is given what the inspection found, and raises to refuse it.

        Returns:
            str: The version, which has been inspected.

        Raises:
            Conflict: If there is or was a simulation with the name.
            Invalid: If the simulation cannot be read.
        """
        async with self._locks[name]:
            async with self._database.read() as connection:
                taken = await repositories.get_simulation(connection, name) is not None
            key = f"{SIMS}/{name}"
            listing = await asyncio.to_thread(self._storage.list, key)
            if taken or listing:
                raise Conflict(
                    f"there is already a simulation {name!r}, or a deleted one had the "
                    f"name; choose another"
                )
            async with self._room:
                found = await self._inspection(name, files, domain.entry_file(files))
            if "error" in found:
                raise Invalid(found["error"])
            check(found["result"])
            return await self._put(name, files, found["result"])

    async def _put(
        self,
        name: str,
        files: Mapping[str, bytes],
        result: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Replaces a folder and records its version, under the lock of its name."""
        key = f"{SIMS}/{name}"
        await self._copy_new(name, files)
        await asyncio.to_thread(self._replace, key, files)
        version = await self._record(name, files, result)
        listing = await asyncio.to_thread(self._storage.list, key)
        self._recorded[name] = self._seen[name] = listing
        self._refused.pop(name, None)
        self._unreadable.pop(name, None)
        return version

    def _replace(self, key: str, files: Mapping[str, bytes]) -> None:
        """Replaces a folder's files, or puts the old ones back when that fails."""
        try:
            before = self._storage.read_folder(key)
        except (OSError, Invalid):
            before = {}  # it cannot be read, which the upload repairs
        try:
            self._write_files(key, files)
        except Exception:
            if before:
                try:
                    self._write_files(key, before)
                except Exception:
                    logger.exception("The old files of %s could not be put back", key)
            raise

    def _write_files(self, key: str, files: Mapping[str, bytes]) -> None:
        """Writes a folder. The entry file goes first and comes last, because a folder
        without one is not used, so a folder that is half written is no version."""
        # First what goes, because an old file can have the name of a new folder
        for path in sorted(self._storage.list(key), key=_is_not_entry):
            if path not in files or not _is_not_entry(path):
                self._storage.delete_file(f"{key}/{path}")
        for path, data in sorted(
            files.items(), key=lambda item: _is_not_entry(item[0]), reverse=True
        ):
            if self._storage.is_folder(f"{key}/{path}"):
                self._storage.delete_folder(f"{key}/{path}")
            self._storage.write(f"{key}/{path}", data)

    async def delete(self, name: str) -> None:
        """Deletes a simulation's folder.

        Args:
            name: The simulation.
        """
        async with self._locks[name]:
            await asyncio.to_thread(self._storage.delete_folder, f"{SIMS}/{name}")
            self._seen.pop(name, None)
            await self._removed(name, disable=True)

    async def _removed(self, name: str, disable: bool) -> None:
        self._recorded.pop(name, None)
        async with self._database.write() as work:
            await repositories.delete_simulation(
                work.connection, name, utc_now(), disable
            )

    async def _record(
        self,
        name: str,
        content: Mapping[str, bytes],
        result: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Records a folder's content as the simulation's current version, with the
        `result` of an inspection that has been made already."""
        known = await self._copy_new(name, content)
        files = digests(content)
        version = version_of(files)
        entry = domain.entry_file(files)
        now = utc_now()
        kind = "python" if entry.endswith(".py") else "yaml"
        async with self._database.write() as work:
            await repositories.save_simulation(
                work.connection, name, kind, version, now
            )
            if known is None:
                await repositories.add_version(
                    work.connection, name, version, files, entry, now
                )
            elif known["parse_status"] == "error":
                # The failure can have come from the environment, so it is tried again
                await repositories.save_inspection(
                    work.connection, name, version, {"parse_status": "pending"}
                )
            if result is not None:
                values = {"parse_status": "ok", **result, "parsed_at": now}
                await repositories.save_inspection(
                    work.connection, name, version, values
                )
            elif known is None or known["parse_status"] != "ok":
                work.after_commit(lambda: self._inspect_later(name, version))
        return version

    async def _copy_new(
        self, name: str, content: Mapping[str, bytes]
    ) -> Optional[Dict[str, Any]]:
        """Copies a version that is not recorded yet, and gives the row of one that
        is."""
        version = version_of(digests(content))
        async with self._database.read() as connection:
            known = await repositories.get_version(connection, name, version)
        if known is None:
            await asyncio.to_thread(self._copy, name, version, content)
        return known

    def _copy(self, name: str, version: str, content: Mapping[str, bytes]) -> None:
        for path, data in content.items():
            self._storage.write(f"{VERSIONS}/{name}/{version}/{path}", data)
        folder = self._settings.cache_dir / name / version
        if not folder.is_dir():
            write_folder(folder, content)

    # Inspection

    async def inspect_failed(self, names: Iterable[str]) -> None:
        """Reads the current versions again that could not be read, because a secret can
        be what they needed.

        Args:
            names: The simulations.
        """
        names = set(names)
        self._read_again |= {one for one in self._inspecting if one[0] in names}
        async with self._database.write() as work:
            rows = await repositories.failed_versions(work.connection, names)
            for row in rows:
                await repositories.save_inspection(
                    work.connection,
                    row["simulation"],
                    row["version"],
                    {"parse_status": "pending"},
                )
        for row in rows:
            self._inspect_later(row["simulation"], row["version"])

    def _inspect_later(self, name: str, version: str, keep: bool = False) -> None:
        if (name, version) in self._inspecting:
            return
        self._inspecting.add((name, version))
        task = asyncio.create_task(self._inspect(name, version, keep))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _inspect(self, name: str, version: str, keep: bool) -> None:
        """Stores what an inspection finds. With `keep`, a version that worked before
        keeps its old result when the new inspection fails."""
        failed = False
        try:
            async with self._room:
                found = await self._inspect_version(name, version)
                while "error" in found and (name, version) in self._read_again:
                    self._read_again.discard((name, version))
                    found = await self._inspect_version(name, version)
            failed = "error" in found
            if keep and failed:
                logger.warning(
                    "Version %s of %s was read again for its graph, which failed: %s",
                    version,
                    name,
                    found["error"],
                )
                return
            if "error" in found:
                values = {"parse_status": "error", "parse_error": found["error"]}
            else:
                values = {"parse_status": "ok", **found["result"]}
            values["parsed_at"] = utc_now()

            async def store() -> None:
                async with self._database.write() as work:
                    await repositories.save_inspection(
                        work.connection, name, version, values
                    )

            # Nothing reads the version again, so its result waits for the database
            await patient(store, "The result of an inspection")
        except Exception:
            logger.exception("Version %s of %s could not be inspected", version, name)
        finally:
            # A secret can be saved while the failure is being stored
            again = failed and (name, version) in self._read_again
            self._inspecting.discard((name, version))
            self._read_again.discard((name, version))
            if again:
                self._inspect_later(name, version, keep)

    async def _inspect_version(self, name: str, version: str) -> Dict[str, Any]:
        async def files() -> Any:
            async with self._database.read() as connection:
                return await repositories.get_version(connection, name, version)

        row = await patient(files, "An inspection")
        assert row is not None  # it has just been recorded
        folder = self._settings.cache_dir / name / version
        try:
            await asyncio.to_thread(
                self._storage.fill_cache, name, version, row["files"], folder
            )
            return await self._inspection(name, folder, row["entry_file"])
        except Exception as exc:  # such as a full disk. Without a result the version
            # would stay pending, and its schedules would start nothing
            logger.exception("Version %s of %s could not be inspected", version, name)
            return {"error": f"the version could not be inspected: {reason_of(exc)}"}

    async def _inspection(
        self, name: str, model: Union[Path, Mapping[str, bytes]], entry: str
    ) -> Dict[str, Any]:
        """What loading a simulation gives: a `result` or an `error`.

        Args:
            name: The simulation, whose secrets the model reads.
            model: The folder of a version, or the files of one that is not kept yet.
            entry: The file that holds the model.
        """
        try:
            # The names are enough to read a model, and its error then holds no value
            secrets = dict.fromkeys(await self._secrets.of(name), MASK)
        except (OSError, SecretError) as exc:
            return {"error": str(exc)}
        self._settings.runs_dir.mkdir(parents=True, exist_ok=True)
        # Beside the runs' folders and not in them, so the sweep does not take it
        work_dir = tempfile.mkdtemp(prefix=_INSPECT_FOLDER, dir=self._settings.work_dir)
        try:
            if isinstance(model, Path):
                folder = model
            else:
                folder = Path(work_dir) / "model"
                await asyncio.to_thread(write_folder, folder, model)
            spec = {
                "folder": str(folder),
                "entry": entry,
                "work_dir": work_dir,
                "env": child_environment(os.environ, "inspection", secrets),
            }
            return await asyncio.to_thread(self._inspect_in_child, spec)
        finally:
            await asyncio.to_thread(shutil.rmtree, work_dir, True)

    def _inspect_in_child(self, spec: Dict[str, Any]) -> Dict[str, Any]:
        """Loads a version in a process of its own, because loading runs the user's
        code, which can hang or end the process."""
        context = multiprocessing.get_context("spawn")
        ours, theirs = context.Pipe()
        process = context.Process(target=child.inspect, args=(theirs, spec))
        child.start(process)
        self._processes.add(process)
        if self._closing:
            child.kill(process)
        theirs.close()
        try:
            # The process's end is waited for too: on Windows the pipe stays open when
            # the process is killed before it has taken its end of it
            ready = multiprocessing.connection.wait(
                [ours, process.sentinel], INSPECT_LIMIT
            )
            if ours.poll(0):
                return protocol.decode(ours.recv_bytes())
            if ready:
                raise EOFError
            return {
                "error": f"loading the simulation took more than {INSPECT_LIMIT:g} s"
            }
        except (EOFError, OSError):
            log = Path(spec["work_dir"]) / child.LOG_FILE
            text = log.read_text(errors="replace")[-2000:] if log.is_file() else ""
            return {
                "error": f"the process ended while it loaded the simulation\n{text}"
            }
        finally:
            process.join(1.0)
            if process.is_alive():
                child.kill(process)
                process.join()
            self._processes.discard(process)
            ours.close()

    def _delete_left_folders(self) -> None:
        """Deletes the folders of inspections that a killed server left. One without
        the lock file is not the server's."""
        for folder in self._settings.work_dir.glob(f"{_INSPECT_FOLDER}*"):
            lock = folder / child.LOCK_FILE
            held = take_lock(lock) if lock.is_file() else None
            if held is not None:
                held.close()
                shutil.rmtree(folder, ignore_errors=True)
