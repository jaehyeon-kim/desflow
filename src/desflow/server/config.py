"""The server's settings, read once from the `DESFLOW_*` environment variables."""

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, Mapping, Optional, Tuple

from desflow.server.errors import ConfigError

LOCAL_HOST = "127.0.0.1"
DEFAULT_PORT = 8090
DEFAULT_PASSWORD = "password"
# How many seconds the answer to a wrong login takes
WRONG_LOGIN_WAIT = 0.5
# Every setting of the server. A run's process is given none of them, so user code
# receives neither the login nor the storage keys
SETTINGS = (
    "DESFLOW_WORK_DIR",
    "DESFLOW_DATABASE_URL",
    "DESFLOW_STORAGE_URI",
    "DESFLOW_STORAGE_ACCESS_KEY_ID",
    "DESFLOW_STORAGE_SECRET_ACCESS_KEY",
    "DESFLOW_MAX_RUNS",
    "DESFLOW_MAX_RUN_FILES_MB",
    "DESFLOW_FAILURE_URL",
    "DESFLOW_EXECUTOR",
    "DESFLOW_AUTH",
    "DESFLOW_USER",
    "DESFLOW_PASSWORD",
    "DESFLOW_ALLOW_DEFAULT_PASSWORD",
    "DESFLOW_OTEL_RUN_METRICS",
    "DESFLOW_SECRET_KEYS",
    "DESFLOW_SECRET_STORE",
    "DESFLOW_MCP_CREATE",
    "DESFLOW_ALLOWED_ORIGINS",
)
_ALSO_HIDDEN = ("NICEGUI_STORAGE_PATH",)
# OpenTelemetry's variables, whose headers can hold a token, and what a user's secret
# store reads its own login from, which would open every secret
_HIDDEN_PREFIXES = ("OTEL_", "DESFLOW_SECRET_")
_METRICS_ADDRESSES = (
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
)


@dataclass(frozen=True)
class Settings:
    """What the server was started with. The secrets are left out of its `repr`.

    Attributes:
        work_dir: Where the server keeps its database, storage and working files.
        database_url: A SQLAlchemy async URL, of SQLite or PostgreSQL.
        storage_uri: The folder of the simulations, as a URI.
        storage_key: The S3 access key id, or None for the usual AWS settings.
        storage_secret: The S3 secret key.
        max_runs: How many runs are active at once.
        max_run_files: The bytes of output files kept for one run.
        failure_url: Where the failure notices go, or None.
        auth: `basic` or `none`.
        user: The login's user name.
        password: The login's password.
        host: The address the server listens on.
        port: The port it listens on.
        executor: `local`, when the server runs the simulations itself, or `postgres`,
            when workers do.
        metrics: Whether an address for OpenTelemetry metrics is set.
        run_metrics: Whether they hold the statistics of the runs.
        secret_keys: The keys that encrypt the secrets, the newest first.
        secret_store: The user's own secret store as `module:Class`, or None.
        mcp_create: Whether the MCP tools can also add simulations.
        allowed_origins: The web sites whose pages may use the REST API.
    """

    work_dir: Path
    database_url: str = field(repr=False)
    storage_uri: str = field(repr=False)
    storage_key: Optional[str] = field(default=None, repr=False)
    storage_secret: Optional[str] = field(default=None, repr=False)
    max_runs: int = 1
    max_run_files: int = 1024 * 1024 * 1024
    failure_url: Optional[str] = field(default=None, repr=False)
    auth: str = "basic"
    user: str = "user"
    password: str = field(default=DEFAULT_PASSWORD, repr=False)
    host: str = LOCAL_HOST
    port: int = DEFAULT_PORT
    executor: str = "local"
    metrics: bool = False
    run_metrics: bool = True
    secret_keys: Tuple[str, ...] = field(default=(), repr=False)
    secret_store: Optional[str] = field(default=None, repr=False)
    mcp_create: bool = False
    allowed_origins: Tuple[str, ...] = ()

    def without_keys(self, text: str) -> str:
        """A message about the storage folder without the keys its URI can hold, before
        an @ or after a ?. The URI is not parsed, because one with a mistake is read
        in another way than it was meant.

        Args:
            text: The message.
        """
        uri = self.storage_uri.partition("?")[0]
        uri = re.sub(r"//.*@", "//", uri, flags=re.DOTALL)
        text = text.replace(self.storage_uri, uri)
        return re.sub(r"\?[^\s']*", "", re.sub(r"//[^\s']*@", "//", text))

    @property
    def runs_dir(self) -> Path:
        """The folder with one working folder for each run."""
        return self.work_dir / "work"

    @property
    def cache_dir(self) -> Path:
        """The local copies of the versions."""
        return self.work_dir / "cache" / "versions"

    @property
    def lock_file(self) -> Optional[Path]:
        """The file whose lock allows one server for each database, or None with
        PostgreSQL, which holds the lock itself."""
        path = self.database_url.removeprefix("sqlite+aiosqlite:///")
        return None if path == self.database_url else Path(path + ".lock")


def read_settings(
    env: Mapping[str, str], host: str = LOCAL_HOST, port: int = DEFAULT_PORT
) -> Settings:
    """Reads the settings and refuses a combination that is not safe.

    Args:
        env: The environment variables.
        host: The address the server listens on.
        port: The port it listens on.

    Raises:
        ConfigError: If a setting is malformed, or would leave the server open to
            other machines without a password of its own.
    """
    work_dir = Path(env.get("DESFLOW_WORK_DIR") or Path.home() / ".desflow")
    work_dir = work_dir.expanduser().absolute()
    settings = Settings(
        work_dir=work_dir,
        database_url=_database_url(env.get("DESFLOW_DATABASE_URL"), work_dir),
        storage_uri=env.get("DESFLOW_STORAGE_URI") or (work_dir / "storage").as_uri(),
        storage_key=env.get("DESFLOW_STORAGE_ACCESS_KEY_ID") or None,
        storage_secret=env.get("DESFLOW_STORAGE_SECRET_ACCESS_KEY") or None,
        max_runs=_count(env, "DESFLOW_MAX_RUNS", os.cpu_count() or 1),
        max_run_files=_count(env, "DESFLOW_MAX_RUN_FILES_MB", 1024) * 1024 * 1024,
        failure_url=_web_address(env.get("DESFLOW_FAILURE_URL")),
        auth=_one_of(env, "DESFLOW_AUTH", ("basic", "none")),
        user=env.get("DESFLOW_USER") or "user",
        password=env.get("DESFLOW_PASSWORD") or DEFAULT_PASSWORD,
        host=host,
        port=port,
        executor=_one_of(env, "DESFLOW_EXECUTOR", ("local", "postgres")),
        metrics=any(env.get(name) for name in _METRICS_ADDRESSES),
        run_metrics=_one_of(env, "DESFLOW_OTEL_RUN_METRICS", ("on", "off")) == "on",
        secret_keys=tuple(
            key.strip()
            for key in (env.get("DESFLOW_SECRET_KEYS") or "").split(",")
            if key.strip()
        ),
        secret_store=env.get("DESFLOW_SECRET_STORE") or None,
        mcp_create=_flag(env, "DESFLOW_MCP_CREATE"),
        allowed_origins=_origins(env.get("DESFLOW_ALLOWED_ORIGINS")),
    )
    if settings.executor == "postgres":
        if settings.lock_file is not None:
            raise ConfigError(
                "workers need a PostgreSQL database. Set DESFLOW_DATABASE_URL, such as "
                "postgresql://user:password@host:5432/desflow"
            )
        if not env.get("DESFLOW_STORAGE_URI"):
            raise ConfigError(
                "workers read the simulations from the storage of the server. Set "
                "DESFLOW_STORAGE_URI to a folder or bucket that all of them reach"
            )
    if (settings.storage_key is None) != (settings.storage_secret is None):
        raise ConfigError(
            "set DESFLOW_STORAGE_ACCESS_KEY_ID and DESFLOW_STORAGE_SECRET_ACCESS_KEY "
            "together, or neither"
        )
    if not (settings.user + settings.password).isascii() or ":" in settings.user:
        raise ConfigError(
            "DESFLOW_USER and DESFLOW_PASSWORD take ASCII characters only, and "
            "DESFLOW_USER no colon, because browsers send others in different ways"
        )
    if host == LOCAL_HOST:
        return settings
    if settings.auth == "none":
        raise ConfigError(
            f"DESFLOW_AUTH=none has no login, so the server listens on {LOCAL_HOST} "
            f"only, not on {host}. Use DESFLOW_AUTH=basic with a DESFLOW_PASSWORD"
        )
    allowed = _flag(env, "DESFLOW_ALLOW_DEFAULT_PASSWORD")
    if settings.password == DEFAULT_PASSWORD and not allowed:
        raise ConfigError(
            f"the server would listen on {host} with the default password, which is "
            f"public. Set DESFLOW_PASSWORD, or DESFLOW_ALLOW_DEFAULT_PASSWORD=true "
            f"when only this machine can reach the port"
        )
    return settings


def child_environment(
    env: Mapping[str, str], run_id: str, secrets: Mapping[str, str]
) -> Dict[str, str]:
    """The environment of a run or an inspection: the server's own, without its
    settings and those of OpenTelemetry, with the secrets of its simulation and the
    run's id.

    Args:
        env: The server's environment variables.
        run_id: The run's id, or `inspection`.
        secrets: The secrets by name, which come before a variable of the server.
    """
    hidden = {*SETTINGS, *_ALSO_HIDDEN}
    kept = {
        name: value
        for name, value in env.items()
        if name not in hidden and not name.startswith(_HIDDEN_PREFIXES)
    }
    return {**kept, **secrets, "DESFLOW_RUN_ID": run_id}


def own_file(path: Path, make: Callable[[], str]) -> str:
    """What a file holds that is made at the first start and that only the server's
    user can read.

    Args:
        path: The file.
        make: Gives its content.
    """
    if not path.exists() or not path.read_text():
        # Under another name first, so a server that is stopped here leaves no file
        # without its content
        part = path.with_name(f"{path.name}.part")
        part.unlink(missing_ok=True)
        new = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with open(new, "w") as text:
            text.write(make())
        part.replace(path)
    return path.read_text().strip()


def _database_url(given: Optional[str], work_dir: Path) -> str:
    if not given:
        return f"sqlite+aiosqlite:///{work_dir / 'desflow.db'}"
    for prefix in ("sqlite+aiosqlite:///", "sqlite:///"):
        path = given.removeprefix(prefix)
        if path != given and path and path != ":memory:":
            return f"sqlite+aiosqlite:///{Path(path).expanduser().absolute()}"
    for prefix in ("postgresql+asyncpg://", "postgresql://", "postgres://"):
        rest = given.removeprefix(prefix)
        if rest != given and rest.partition("/")[2]:
            # The driver takes the values of `sslmode` under another name
            return "postgresql+asyncpg://" + re.sub(r"([?&])sslmode=", r"\1ssl=", rest)
    # The value is not shown, because it can hold a password
    raise ConfigError(
        "DESFLOW_DATABASE_URL is a SQLite file, such as sqlite:////data/desflow.db, or "
        "a PostgreSQL database, such as postgresql://user:password@host:5432/desflow"
    )


def _count(env: Mapping[str, str], name: str, default: int) -> int:
    text = env.get(name)
    if not text:
        return default
    if not text.strip().isdecimal() or int(text) < 1:
        raise ConfigError(f"{name} is a whole number of 1 or more, got {text!r}")
    return int(text)


def _flag(env: Mapping[str, str], name: str) -> bool:
    text = (env.get(name) or "false").strip().lower()
    if text not in ("true", "false"):
        raise ConfigError(f"{name} is true or false, got {text!r}")
    return text == "true"


def _one_of(env: Mapping[str, str], name: str, choices: "tuple[str, ...]") -> str:
    text = env.get(name) or choices[0]
    if text not in choices:
        raise ConfigError(f"{name} is {' or '.join(choices)}, got {text!r}")
    return text


def _origins(given: Optional[str]) -> Tuple[str, ...]:
    """The web sites of a list with commas, as a browser names them."""
    origins = [one.strip().lower() for one in (given or "").split(",") if one.strip()]
    for origin in origins:
        if not re.fullmatch(r"https?://[^/\s*?#@]+", origin):
            raise ConfigError(
                "DESFLOW_ALLOWED_ORIGINS takes web sites without a path, such as "
                f"https://example.com, with commas between them, got {origin!r}"
            )
    return tuple(origins)


def _web_address(given: Optional[str]) -> Optional[str]:
    if given and not given.startswith(("http://", "https://")):
        # The value is not shown, because it can hold a token
        raise ConfigError("DESFLOW_FAILURE_URL starts with http:// or https://")
    return given or None
