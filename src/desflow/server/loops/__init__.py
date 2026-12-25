"""The loops that run beside the server's requests."""

import asyncio
import logging
from typing import Awaitable, Callable

from desflow.server.db import is_outage, reason_of

logger = logging.getLogger(__name__)


async def repeat(work: Callable[[], Awaitable[None]], every: float, what: str) -> None:
    """Calls a function again and again; an error in one call is logged and the next
    one runs as usual.

    Args:
        work: The function.
        every: The seconds between the end of a call and the next one.
        what: What the function does, for the log.
    """
    while True:
        try:
            await work()
        except Exception as exc:
            # A database that cannot be reached says so in one line, each time
            text, known = "%s failed; it is tried again in %g s%s", is_outage(exc)
            why = f": {reason_of(exc)}" if known else ""
            logger.error(text, what, every, why, exc_info=not known)
        await asyncio.sleep(every)
