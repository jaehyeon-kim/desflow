"""How a model is split into runs in step: `Split`, and `part` for a model that divides
work itself."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, Union

from desflow.utils import checked_seconds, checked_whole

# The lists of a `Split` that say what happens to a part of the model
SPLIT_LISTS = ("share", "add", "own")


@dataclass(frozen=True)
class Split:
    """
    Splits one run of a model into several runs that go on in step.

    Each run is a process of its own. It takes its share of the arrivals, and at the end
    of each window it receives the changes that the others made to the shared data. A
    model that reads no shared data gains nothing from the exchange, and needs only
    `runs` and `window`.

    The parts are named as in a blueprint: `tasks.set_status`, `variables.stock`,
    `resources.packers`, `arrivals.orders`. A `*` at the end of a name in `own` stands
    for any ending.

    Attributes:
        runs (int): How many runs. 1 runs the model as one.
        window (Union[int, float, str, None]): The simulated time after which a run sees
            the changes of the others, in seconds or as a duration such as `"1 hour"`. It
            is needed with more than one run.
        share (List[str]): The tasks whose rows, and the variables whose values, every
            run sees. The last change holds.
        add (List[str]): The variables that hold numbers and whose changes are added up.
        own (List[str]): The parts that each run has for itself.

    Raises:
        ValueError: If a setting is not of the form above, or a name is in two lists.
    """

    runs: int
    window: Union[int, float, str, None] = None
    share: List[str] = field(default_factory=list)
    add: List[str] = field(default_factory=list)
    own: List[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        checked_whole(self.runs, "run.split.runs", 1)
        if self.window is not None:
            window = checked_seconds(self.window, "run.split.window")
            if not window > 0:
                raise ValueError(f"run.split.window is above 0, got {self.window!r}")
            object.__setattr__(self, "window", window)
        seen: Dict[str, str] = {}
        for key in SPLIT_LISTS:
            names = getattr(self, key)
            if not isinstance(names, (list, tuple)) or not all(
                isinstance(name, str) for name in names
            ):
                raise ValueError(
                    f"run.split.{key} is a list of names such as variables.stock, got "
                    f"{names!r}"
                )
            object.__setattr__(self, key, list(names))
            for name in names:
                if name in seen:
                    raise ValueError(
                        f"run.split: {name} is in {seen[name]} and in {key}"
                        if seen[name] != key
                        else f"run.split.{key}: {name} is there twice"
                    )
                seen[name] = key

    def owns(self, name: str) -> bool:
        """Whether each run has a part of the model for itself.

        Args:
            name: The part, such as `resources.packers`.
        """
        return any(
            name.startswith(own[:-1]) if own.endswith("*") else name == own
            for own in self.own
        )


# Which run of a split this process is, and of how many, which a run's process sets
# before it loads the model
_PART: Tuple[int, int] = (0, 1)


def part() -> Tuple[int, int]:
    """
    Which run of a split this one is, for a model that divides work itself.

    Returns:
        Tuple[int, int]: The number of this run, from 0, and the number of runs. It is
            `(0, 1)` in a run that is not split.

    Example:
        ```python
        index, runs = part()
        for number in range(index, 500, runs):
            env.process(customer(number))
        ```
    """
    return _PART


def set_part(index: int, runs: int) -> None:
    """Sets what `part` returns in this process.

    Args:
        index: The number of the run, from 0.
        runs: The number of runs.
    """
    global _PART
    _PART = (index, runs)


def time_text(seconds: Any) -> str:
    """Seconds in the largest unit that gives a whole number, such as `1 hour`.

    Args:
        seconds: The time.
    """
    for unit, length in (("day", 86400), ("hour", 3600), ("minute", 60)):
        count, rest = divmod(seconds, length)
        if count and not rest:
            return f"{count:g} {unit}{'' if count == 1 else 's'}"
    return f"{seconds:g} s"


def split_text(split: Optional[Split]) -> Optional[str]:
    """One line that says how a model is split, or None when it is not.

    Args:
        split: The setting.
    """
    if split is None or split.runs == 1:
        return None
    shared = [f"{name} (last change)" for name in split.share]
    shared += [f"{name} (added)" for name in split.add]
    window = f", window {time_text(split.window)}" if split.window else ""
    ending = f"; shared: {', '.join(shared)}" if shared else ""
    return f"{split.runs} runs in step{window}{ending}"
