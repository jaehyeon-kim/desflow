"""The secrets of the simulations: kept encrypted in the server's database, or in a store
of the user's own."""

import asyncio
import importlib
import json
import logging
import re
import threading
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, TypeVar

from cryptography.fernet import Fernet, InvalidToken, MultiFernet

from desflow.server import repositories
from desflow.server.config import Settings, own_file
from desflow.server.db import Database, utc_now
from desflow.server.errors import ConfigError, Conflict, Invalid, NotFound, ServerError
from desflow.server.secret_store import SecretInfo, SecretRequest, SecretStore

logger = logging.getLogger(__name__)

T = TypeVar("T")
# How long a method of a user's store may take
STORE_LIMIT = 30.0
# How many calls to it may be unanswered at once, each in a thread of its own
STORE_CALLS = 20
# What the environment of a process can hold on every system
LONGEST_VALUE = 32_000
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# They would change the server's own settings or which code a run loads
_REFUSED = re.compile(r"DESFLOW_.*|PATH|PYTHON.*|LD_.*|DYLD_.*", re.IGNORECASE)
_NO_KEY = (
    "the server has no key to encrypt secrets with. Make one with desflow serve "
    "--new-secret-key, and set DESFLOW_SECRET_KEYS to it for the server and each worker"
)
_ELSEWHERE = "the store that DESFLOW_SECRET_STORE names is changed elsewhere"


class SecretError(ServerError):
    """The secrets of a simulation cannot be read, so its runs do not start."""


class StoreBusy(SecretError):
    """The user's store has too many calls without an answer to get another."""


def new_key() -> str:
    """A new key for `DESFLOW_SECRET_KEYS`."""
    return Fernet.generate_key().decode()


def check_secret(name: str, value: Optional[str]) -> None:
    """Refuses a name or a value that a run cannot get.

    Args:
        name: The environment variable.
        value: Its value, or None when it stays.

    Raises:
        Invalid: If one of them is not allowed. The text does not hold the value.
    """
    if not _NAME.fullmatch(name):
        raise Invalid(
            f"{name!r} is not a name of a secret: use letters, digits and underscores, "
            f"and start with a letter or an underscore"
        )
    if _REFUSED.fullmatch(name):
        raise Invalid(
            f"a secret cannot be named {name}: DESFLOW_*, PATH, PYTHON*, LD_* and "
            f"DYLD_* change how the server or a run works"
        )
    if value is not None and (not value or "\0" in value or len(value) > LONGEST_VALUE):
        raise Invalid(
            f"the value of {name} is a text of 1 to {LONGEST_VALUE:,} characters "
            f"without a NUL character"
        )


class Secrets:
    """Reads and changes the secrets of the simulations.

    Args:
        settings: The settings, with the keys and the store.
        database: The database, which holds them unless the settings name a store.

    Raises:
        ConfigError: If a key is malformed or the store cannot be loaded.
    """

    def __init__(self, settings: Settings, database: Database):
        self._database = database
        self._store = _load(settings.secret_store) if settings.secret_store else None
        self._keys: Optional[MultiFernet] = None
        self._key_count = 0
        self._calls = threading.BoundedSemaphore(STORE_CALLS)
        # One change of the user's store at a time, and none while one that did not
        # answer can still write its value
        self._changing = asyncio.Lock()
        self._changes = threading.BoundedSemaphore(1)
        if self._store is not None:
            return
        keys = list(settings.secret_keys)
        file = settings.work_dir / "secret.key"
        if settings.lock_file is not None and (not keys or file.exists()):
            # A server with SQLite is alone, so it can make its own key
            keys.append(own_file(file, new_key))
        if keys:
            try:
                self._keys = MultiFernet([Fernet(key) for key in keys])
            except ValueError:
                raise ConfigError(
                    "a key for secrets cannot be read. DESFLOW_SECRET_KEYS holds keys "
                    "that desflow serve --new-secret-key printed, with commas between "
                    f"them, and {file} holds one"
                ) from None
        self._key_count = len(keys)

    @property
    def cannot_change(self) -> Optional[str]:
        """Why secrets cannot be added here, or None when they can."""
        if self._store is None:
            return _NO_KEY if self._keys is None else None
        return None if _has(self._store, "put") else _ELSEWHERE

    async def start(self) -> None:
        """Encrypts every secret again with the first key, after a key was added."""
        if self._keys is None or self._key_count < 2:
            return
        async with self._database.write() as work:
            for row in await repositories.secrets(work.connection):
                try:
                    content = self._keys.rotate(row["content"].encode()).decode()
                except InvalidToken:
                    logger.warning("No key opens the secret %s.", row["name"])
                    continue
                await repositories.save_secret(
                    work.connection, {"name": row["name"], "content": content}
                )

    async def of(self, simulation: str) -> Dict[str, str]:
        """The secrets of a simulation, by name.

        Args:
            simulation: The simulation.

        Raises:
            SecretError: If one cannot be read, or the store fails.
        """
        if self._store is not None:
            request = SecretRequest(simulation=simulation)
            return _checked(await self._ask(lambda store: store.read(request)))
        async with self._database.read() as connection:
            rows = await repositories.secrets(connection)
        return {
            row["name"]: self._open(row)
            for row in rows
            if simulation in row["simulations"]
        }

    def _open(self, row: Mapping[str, Any]) -> str:
        """The value of a row, which is read only when the row is as it was written."""
        name = row["name"]
        if self._keys is None:
            raise SecretError(f"the secret {name} cannot be read: {_NO_KEY}")
        try:
            held = json.loads(self._keys.decrypt(row["content"].encode()))
        except InvalidToken:
            raise SecretError(
                f"the secret {name} cannot be read, because no key of "
                f"DESFLOW_SECRET_KEYS opens it"
            ) from None
        if (held["name"], held["simulations"]) != (name, row["simulations"]):
            raise SecretError(
                f"the secret {name} was changed in the database and not by the server, "
                f"so no run gets it. Save it again"
            )
        return held["value"]

    async def list(self) -> List[SecretInfo]:
        """Every secret by name, without its value."""
        if self._store is not None:
            if not _has(self._store, "list"):
                return []
            found = await self._ask(lambda store: list(store.list()))
            return sorted(found, key=lambda one: one.name)
        async with self._database.read() as connection:
            rows = await repositories.secrets(connection)
        return [
            SecretInfo(
                name=row["name"],
                simulations=tuple(row["simulations"]),
                created_at=row["created_at"],
                updated_at=row["updated_at"],
                updated_by=row["updated_by"],
            )
            for row in rows
        ]

    async def put(
        self,
        name: str,
        value: Optional[str],
        simulations: Sequence[str],
        actor: Optional[str],
    ) -> str:
        """Adds or replaces a secret.

        Args:
            name: The environment variable that a run reads it from.
            value: Its value, or None to keep the value it has.
            simulations: The simulations whose runs get it.
            actor: Who asked for it.

        Returns:
            str: Its value, or an empty text when a store of the user's keeps it.

        Raises:
            Conflict: If secrets are not changed here.
            NotFound: If the value is to stay and there is no such secret.
            SecretError: If the store fails, or the value that stays cannot be read.
        """
        names = sorted(set(simulations))
        if self.cannot_change is not None:
            raise Conflict(self.cannot_change)
        if self._store is not None:
            await self._change(lambda store: store.put(name, value, names, actor))
            return value or ""
        assert self._keys is not None  # else it cannot be changed
        async with self._database.write() as work:
            rows = await repositories.secrets(work.connection)
            held = next((row for row in rows if row["name"] == name), None)
            if value is None:
                if held is None:
                    raise NotFound(f"there is no secret {name}, so it needs a value")
                value = self._open(held)
            content = json.dumps({"name": name, "simulations": names, "value": value})
            now = utc_now()
            row = {
                "name": name,
                "simulations": names,
                "content": self._keys.encrypt(content.encode()).decode(),
                "updated_at": now,
                "updated_by": actor,
            }
            if held is None:
                row["created_at"] = now
            await repositories.save_secret(work.connection, row, new=held is None)
        return value

    async def delete(self, name: str) -> None:
        """Deletes a secret. A run that is active keeps the value it started with.

        Args:
            name: The secret.

        Raises:
            Conflict: If secrets are not deleted here.
            NotFound: If there is no such secret.
            SecretError: If the store fails.
        """
        if self._store is not None:
            if not _has(self._store, "delete"):
                raise Conflict(_ELSEWHERE)
            await self._change(lambda store: store.delete(name))
            return
        async with self._database.write() as work:
            if not await repositories.delete_secret(work.connection, name):
                raise NotFound(f"there is no secret {name}")

    async def _change(self, call: Callable[[SecretStore], None]) -> None:
        """Calls a method that changes the user's store, after the change before."""

        def change(store: SecretStore) -> None:
            try:
                call(store)
            finally:
                self._changes.release()

        async with self._changing:
            if not self._changes.acquire(blocking=False):
                raise SecretError(
                    "the secret store has not finished an earlier change, so nothing "
                    "is changed until it has"
                )
            try:
                await self._ask(change)
            except StoreBusy:
                self._changes.release()  # it was not called
                raise

    async def _ask(self, call: Callable[[SecretStore], T]) -> T:
        """Calls a method of the user's store in a thread of its own, so one that hangs
        holds up neither the server nor its end."""
        assert self._store is not None  # the caller has looked
        loop, store = asyncio.get_running_loop(), self._store
        answer: "asyncio.Future[T]" = loop.create_future()

        if not self._calls.acquire(blocking=False):
            raise StoreBusy(
                f"the secret store has not answered {STORE_CALLS} calls, so it is not "
                "asked again until it answers one"
            )

        def settle(result: Any, error: Optional[str]) -> None:
            if answer.done():
                return
            if error is None:
                answer.set_result(result)
            else:
                answer.set_exception(SecretError(f"the secret store failed: {error}"))

        def work() -> None:
            result, error = None, None
            try:
                result = call(store)
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
            finally:
                self._calls.release()
            try:
                loop.call_soon_threadsafe(settle, result, error)
            except RuntimeError:
                pass  # the server has stopped

        threading.Thread(target=work, daemon=True).start()
        try:
            return await asyncio.wait_for(answer, STORE_LIMIT)
        except TimeoutError:
            raise SecretError(
                f"the secret store did not answer in {STORE_LIMIT:g} seconds"
            ) from None


def _has(store: SecretStore, method: str) -> bool:
    """Whether a store has an optional method."""
    return getattr(type(store), method) is not getattr(SecretStore, method)


def _checked(found: Any) -> Dict[str, str]:
    """What a store's `read` gave, once a run can get it."""
    if not isinstance(found, Mapping):
        raise SecretError("the secret store's read gave no mapping of names to values")
    for name, value in found.items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise SecretError("the secret store gave a name or a value that is no text")
        try:
            check_secret(name, value)
        except Invalid as exc:
            raise SecretError(f"the secret store gave a wrong secret: {exc}") from None
    return dict(found)


def _load(place: str) -> SecretStore:
    """Makes the store that `DESFLOW_SECRET_STORE` names."""
    module, _, name = place.partition(":")
    try:
        found = getattr(importlib.import_module(module), name)
        store = found()
    except Exception as exc:
        raise ConfigError(
            f"DESFLOW_SECRET_STORE names {place!r}, which cannot be used: "
            f"{type(exc).__name__}: {exc}"
        ) from exc
    if not isinstance(store, SecretStore) or not _has(store, "read"):
        raise ConfigError(
            f"DESFLOW_SECRET_STORE names {place!r}, which is no subclass of "
            f"desflow.server.SecretStore with a read method"
        )
    return store
