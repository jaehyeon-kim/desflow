"""What an evaluation of an AI agent plants and how it scores the answer. Nothing here
reads a file, a database or a clock, and no language model takes part."""

from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Tuple

import numpy as np

from desflow.blueprint.agent_blocks import NO_FAULT

# Keeps the draws apart from every other sequence of the same seed
_SEQUENCE = 0x6576616C
# How far from the real time an answer may be, as a share of the length of the run
TIME_WITHIN = 0.1


class Planted(NamedTuple):
    """The fault of one evaluation.

    Attributes:
        fault: Its name, or `none`.
        at: The seconds from the start of the run at which it begins, or None.
    """

    fault: str
    at: Optional[float]


def planted(block: Mapping[str, Any], seed: int) -> Planted:
    """Draws whether there is a fault, which one and when.

    Args:
        block: The `evaluation` block of the version.
        seed: The seed. The same one gives the same answer.
    """
    random = np.random.default_rng([_SEQUENCE, seed])
    # Each is drawn whatever the others are, so the draws do not depend on each other
    none, which, when = random.random(3)
    if none < block["no_fault"]:
        return Planted(NO_FAULT, None)
    # PostgreSQL does not keep the order of the file
    names = sorted(block["faults"])
    name = names[int(which * len(names))]
    at = block["faults"][name]["at"]
    if isinstance(at, Mapping):
        at = at["low"] + float(when) * (at["high"] - at["low"])
    return Planted(name, float(at))


def steps_of(block: Mapping[str, Any], fault: Planted) -> List[Dict[str, Any]]:
    """The scenario steps that plant a fault.

    Args:
        block: The `evaluation` block of the version.
        fault: What `planted` drew.
    """
    if fault.at is None:
        return []
    return [
        {
            "at": fault.at,
            **{key: value for key, value in step.items() if key != "key" or value},
        }
        for step in block["faults"][fault.fault]["steps"]
    ]


def needs_goal(block: Mapping[str, Any], fault: str, answer: Mapping[str, Any]) -> bool:
    """Whether the rest of the run says something about the score.

    Args:
        block: The `evaluation` block of the version.
        fault: The planted fault, or `none`.
        answer: The answer of the agent.
    """
    return block["goal"] is not None and fault != NO_FAULT and answer["fault"] == fault


def score(
    block: Mapping[str, Any],
    fault: Planted,
    answer: Mapping[str, Any],
    clock: Tuple[float, float],
    measured: Optional[float],
) -> Tuple[float, Dict[str, float]]:
    """The score of an answer, from 0 to 1, and its parts, each 0 or 1.

    Args:
        block: The `evaluation` block of the version.
        fault: What `planted` drew.
        answer: The `fault` and the `began_at` of the answer.
        clock: The simulation time at the start and at the end of the run.
        measured: The measure of the goal after the answer, or None without one.
    """
    if answer["fault"] != fault.fault:
        return 0.0, {"fault": 0.0}
    parts = {"fault": 1.0}
    if fault.at is None:
        return 1.0, parts
    start, end = clock
    given = answer["began_at"]
    near = given is not None and (
        abs(given - (start + fault.at)) <= TIME_WITHIN * (end - start)
    )
    parts["began_at"] = float(near)
    goal = block["goal"]
    if goal is not None:
        parts["goal"] = float(
            measured is not None
            and (goal["min"] is None or measured >= goal["min"])
            and (goal["max"] is None or measured <= goal["max"])
        )
    return sum(parts.values()) / len(parts), parts
