"""The loops that run beside the server's requests."""

import asyncio
import logging
from typing import Awaitable, Callable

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
        except Exception:
            logger.exception("%s failed; it is tried again in %g s", what, every)
        await asyncio.sleep(every)
