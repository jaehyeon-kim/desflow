"""The parts of a running server, which `create_app` builds and every service and view
is given."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Callable, Optional, Set

from desflow.server.config import Settings
from desflow.server.db import Database, utc_now
from desflow.server.storage import Storage
from desflow.server.turns import Turns

if TYPE_CHECKING:
    from desflow.server.executors.base import Executor
    from desflow.server.kept_secrets import Secrets
    from desflow.server.loops.file_sync import FileSync


@dataclass
class Server:
    """The parts of a running server.

    Attributes:
        settings: What it was started with.
        database: Its database.
        storage: Its storage folder.
        executor: What starts its runs.
        files: What reads the simulations from the storage.
        secrets: What reads and changes the secrets of the simulations.
        clock: Gives the time now to the schedules.
        started_at: When it was made.
        scheduler_pass_at: When the scheduler's last completed pass began, or None
            before the first.
        evaluation_turns: Lets the calls of one evaluation take turns.
        evaluation_calls: The calls that are being carried out.
    """

    settings: Settings
    database: Database
    storage: Storage
    executor: "Executor"
    files: "FileSync"
    secrets: "Secrets"
    clock: Callable[[], datetime] = utc_now
    started_at: datetime = field(default_factory=utc_now)
    scheduler_pass_at: Optional[datetime] = None
    evaluation_turns: Turns = field(default_factory=Turns)
    evaluation_calls: "Set[asyncio.Task[Any]]" = field(default_factory=set)
