"""What a program that hosts a run, such as `desflow serve`, is told while it runs.

A `RunObserver` is given to the run's environment beside the model's own sinks. It is
called in the simulation's thread, so its functions return at once. A sink is no use
for this: every sink shares one queue thread, and a sink that stops consuming stops the
simulation.
"""

from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional

# How often a paced run with an observer looks up from its wait, in real seconds
WAIT_SLICE = 0.1


@dataclass(frozen=True)
class RunObserver:
    """The functions a run calls for the program that hosts it.

    Attributes:
        on_record: Takes each record the run publishes after its warm-up, except the
            event trace, in the shape a sink receives it. It also takes the
            statistics above the model's own level, which no sink receives.
        before_step: Called before each event the environment processes, so a
            parameter change can be made between two events.
        while_waiting: Called every `WAIT_SLICE` real seconds while a paced run waits
            for its next event. When it returns True, `before_step` is called at the
            simulation time the wall clock has reached, so a change does not wait for
            the next event. No event is added while it returns False.
        on_close: Called once when the run begins to close, before its sinks are
            flushed.
        stats_level: The lowest level of statistics the run collects. The model's own
            sinks still receive only what the model's level asks for.
        on_visit: Takes each entity as it leaves and each task instance as it
            ends, as `core.visits.ObservedVisits` describes. When it returns False,
            what still goes on is given as `unfinished` and nothing after it.
        on_level: Takes the category, the name, the time and the readings of a
            resource, store or container each time they change. It is called only
            with `on_visit`.
    """

    on_record: Callable[[Dict[str, Any]], None]
    before_step: Callable[[], None]
    while_waiting: Callable[[], bool]
    on_close: Callable[[], None]
    stats_level: str = "typical"
    on_visit: Optional[Callable[[Dict[str, Any]], bool]] = None
    on_level: Optional[Callable[[str, str, float, Dict[str, Any]], None]] = None
