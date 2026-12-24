"""The parts of a running server, which `create_app` builds and every service and view
is given."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Callable, Optional

from desflow.server.config import Settings
from desflow.server.db import Database, utc_now
from desflow.server.storage import Storage

if TYPE_CHECKING:
    from desflow.server.executors.base import Executor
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
        clock: Gives the time now to the schedules.
        started_at: When it was made.
        scheduler_pass_at: When the scheduler's last completed pass began, or None
            before the first.
    """

    settings: Settings
    database: Database
    storage: Storage
    executor: "Executor"
    files: "FileSync"
    clock: Callable[[], datetime] = utc_now
    started_at: datetime = field(default_factory=utc_now)
    scheduler_pass_at: Optional[datetime] = None
