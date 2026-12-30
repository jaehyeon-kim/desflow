"""The parts of a running server, which `create_app` builds and every service and view
is given."""

import asyncio
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Set, Tuple

from desflow.server.config import Settings
from desflow.server.db import Database, utc_now
from desflow.server.storage import Storage
from desflow.server.turns import Turns

if TYPE_CHECKING:
    from desflow.server.executors.base import Executor
    from desflow.server.kept_secrets import Secrets
    from desflow.server.loops.file_sync import FileSync
    from desflow.server.schemas import ParamChange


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
        evaluation_steps: The step that each busy evaluation works on, and since when.
        changes: The parameter changes of the runs that were looked at last, by the
            id of the run.
        storage_look: The last look at the storage for the health check.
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
    evaluation_steps: Dict[str, Tuple[int, float]] = field(default_factory=dict)
    changes: "OrderedDict[str, List[ParamChange]]" = field(default_factory=OrderedDict)
    storage_look: "Optional[asyncio.Task[Any]]" = None
