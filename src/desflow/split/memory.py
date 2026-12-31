"""When the processes of a split look for reference cycles that nobody uses any more.

Python looks through all objects of a process each time their number has grown by a
quarter. In a large model that takes a second or more and often frees nothing. The runs of
a split would each do it in another window, and all the others would wait each time. So
each of them puts it off, and all do it together at the end of a window, once one of them
has twice the objects that it had the time before. The memory of a model that makes cycles
stays bounded in this way.
"""

import gc
import logging

logger = logging.getLogger(__name__)

# The growth, in objects, that is too small to look for cycles: some 20 MB
_SMALLEST_GROWTH = 200_000

# How much more than that a run may grow inside one window, which can be long, until it
# looks for cycles without the others
_WITHIN_A_WINDOW = 4


class Collector:
    """Puts off the full collections of a process that desflow has started, and says when
    one is due.

    A model that changes the settings of `gc` itself keeps its own, and then none of this
    happens.
    """

    def __init__(self) -> None:
        self._young = gc.get_threshold()[:2]
        # How many objects are new, at most, for each step of the third count
        self._step = max(self._young[0], 1) * (self._young[1] + 1)
        self._allowed = 0
        self._ours = gc.get_threshold()
        self._set(len(gc.get_objects()))

    def _set(self, held: int) -> None:
        """Allows the process to grow to twice the objects that it holds."""
        self._allowed = max(held, _SMALLEST_GROWTH)
        self._ours = (
            *self._young,
            max(_WITHIN_A_WINDOW * self._allowed // self._step, 1),
        )
        gc.set_threshold(*self._ours)

    def _in_charge(self) -> bool:
        return gc.isenabled() and gc.get_threshold() == self._ours

    def is_due(self) -> bool:
        """Whether the process has grown so much that a full collection is due."""
        return self._in_charge() and gc.get_count()[2] * self._step >= self._allowed

    def collect(self) -> None:
        """Does a full collection, which all runs do at the end of the same window."""
        if self._in_charge():
            freed = gc.collect()
            self._set(len(gc.get_objects()))
            logger.debug(f"Freed {freed} objects that only referred to each other.")
