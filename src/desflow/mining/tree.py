"""Process trees: nested blocks that describe the order of activities."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Mapping, Set, Tuple


class Kind(str, Enum):
    """The kinds of block of a process tree."""

    ACTIVITY = "activity"
    SEQUENCE = "seq"
    CHOICE = "xor"
    PARALLEL = "par"
    LOOP = "loop"
    SILENT = "tau"
    ANY_ORDER = "any"


@dataclass(frozen=True)
class Node:
    """One block of a process tree.

    Attributes:
        kind: The kind of block.
        name: The activity's name, for an activity.
        children: The blocks inside it. A loop has two: its body, then what is done
            before the body is repeated.
        count: How often the log passes through the block.
        follows: For a block with no order, how often each activity follows another.
            An empty name is the start or the end of the block.
    """

    kind: Kind
    name: str = ""
    children: Tuple["Node", ...] = ()
    count: int = 0
    follows: Mapping[Tuple[str, str], int] = field(default_factory=dict)

    def activities(self) -> Set[str]:
        """The names of the activities in the block, at any depth."""
        if self.kind is Kind.ACTIVITY:
            return {self.name}
        if self.kind is Kind.ANY_ORDER:
            return {name for pair in self.follows for name in pair if name}
        return {name for child in self.children for name in child.activities()}

    def __str__(self) -> str:
        """The block as text, such as `seq(receive, par(check_credit, check_stock))`.
        The children of a block that sets no order among them are sorted."""
        if self.kind is Kind.ACTIVITY:
            return self.name
        if self.kind is Kind.SILENT:
            return "tau"
        if self.kind is Kind.ANY_ORDER:
            texts = sorted(self.activities())
        else:
            texts = [str(child) for child in self.children]
        if self.kind in (Kind.CHOICE, Kind.PARALLEL):
            texts.sort()
        return f"{self.kind.value}({', '.join(texts)})"
