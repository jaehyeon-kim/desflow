"""What answers the decisions of a run, and the function every source calls with an
answer."""

import asyncio
from typing import Any, Dict, Protocol


class Answer(Protocol):
    """The function a source calls with each answer, from its own event loop."""

    def __call__(self, request_id: str, value: Any = None, error: Any = None) -> None:
        """Gives the answer of one request.

        Args:
            request_id: The `id` of the request.
            value: The answer, any JSON value.
            error: Why there is no answer. The run then uses the task's `default`.
        """
        ...


class BaseDecisions:
    """
    The base class of what answers a run's decisions, such as a Kafka topic pair or a
    Python function.

    A subclass writes `run`. One object can serve several runs, one after another, so
    it keeps its settings only, and no state of a run.

    Attributes:
        wait_limit (float): How many real seconds a run at factor 0 waits for an
            answer before it uses the default.
        needs_ingress (bool): True for a source outside the process. A run without its
            ingress, such as a replication, then uses the default of each decision.
    """

    wait_limit: float = 60.0
    needs_ingress: bool = False

    async def run(
        self, requests: "asyncio.Queue[Dict[str, Any]]", answer: Answer
    ) -> None:
        """Answers requests until it is cancelled, which the end of the run does.

        Args:
            requests: The requests, in the order the model made them.
            answer: The function that takes each answer.

        Raises:
            NotImplementedError: Always, in this base class.
        """
        raise NotImplementedError
