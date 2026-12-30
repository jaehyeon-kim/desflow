"""Decisions that a program outside the run answers over two Kafka topics."""

import asyncio
import inspect
import json
import logging
from typing import Any, Dict, List, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import MessageSizeTooLargeError

from desflow.connectors._checks import checked_poll
from desflow.connectors._retry import next_delay
from desflow.connectors.admin.kafka import (
    KafkaAdminConnector,
    admin_settings,
    apply_topic_policies,
    with_security,
)
from desflow.connectors.admin.kafka import topic_policy as read_topic_policy
from desflow.connectors.decisions.base import Answer, BaseDecisions

logger = logging.getLogger(__name__)

# The requests that are sent before the answer of Kafka to them is waited for
_MOST_AT_ONCE = 500


class KafkaDecisions(BaseDecisions):
    """
    Sends each request to one topic and reads the answers from another, both as JSON.

    A request holds `id`, `key`, `visit`, `task`, `sim_ts` and `send`, and its message
    key is the entity's key. An answer holds the `id` of its request and `value`. The
    first request is sent after the consumer of the answers has its partitions, so no
    answer is missed. A lost connection is made again, and the requests that were not
    sent then follow.
    """

    needs_ingress = True

    def __init__(
        self,
        bootstrap_servers: str,
        request_topic: str,
        answer_topic: str,
        topic_policy: Any = None,
        wait_limit: float = 60.0,
        ssl: Optional[Dict[str, Any]] = None,
        sasl_oauth_token_provider: Any = None,
        **kwargs: Any,
    ):
        """
        Keeps the topics and the connection's settings.

        Args:
            bootstrap_servers: The Kafka broker address or list of addresses.
            request_topic: The topic each request is written to.
            answer_topic: The topic the answers are read from.
            topic_policy: How both topics are treated before the run, as
                `KafkaIngress` takes it. `create`, the default, creates a missing one.
            wait_limit: How many real seconds a run at factor 0 waits for an answer
                before it uses the default.
            ssl: The keys `cafile`, `certfile`, `keyfile` and `password`, as
                `KafkaIngress` takes them.
            sasl_oauth_token_provider: The token provider, as `KafkaIngress` takes it.
            **kwargs: Settings of both the consumer and the producer of aiokafka, such
                as `security_protocol`.

        Raises:
            ValueError: If the two topics are the same, or a setting is malformed
                or not one that both clients take.
        """
        if request_topic == answer_topic:
            raise ValueError(
                f"request_topic and answer_topic are both {request_topic!r}; the "
                "requests and the answers need a topic each"
            )
        self.bootstrap_servers = bootstrap_servers
        self.request_topic = request_topic
        self.answer_topic = answer_topic
        self.topic_policy = read_topic_policy(topic_policy)
        self.wait_limit = checked_poll(wait_limit, "wait_limit")
        for client in (AIOKafkaConsumer, AIOKafkaProducer):
            taken = inspect.signature(client).parameters
            for name in kwargs:
                if name not in taken:
                    raise ValueError(
                        f"{name} is not a setting of {client.__name__}; the settings "
                        "go to the consumer of the answers and the producer of the "
                        "requests, so both must take them"
                    )
        self.kwargs = with_security(kwargs, ssl, sasl_oauth_token_provider)

    def _create_topics(self) -> bool:
        """Applies the topic policy to both topics; False when it failed."""
        try:
            apply_topic_policies(
                KafkaAdminConnector(
                    bootstrap_servers=self.bootstrap_servers,
                    **admin_settings(self.kwargs),
                ),
                dict.fromkeys(
                    (self.request_topic, self.answer_topic), self.topic_policy
                ),
            )
        except Exception as error:
            logger.warning(f"Could not create the topics of the decisions: {error}")
            return False
        return True

    async def run(
        self, requests: "asyncio.Queue[Dict[str, Any]]", answer: Answer
    ) -> None:
        """Sends the requests and passes on the answers.

        Args:
            requests: The requests, in the order the model made them.
            answer: The function that takes each answer.
        """
        ready = False
        unsent: List[Dict[str, Any]] = []
        # Where the answers were read to, so a new connection goes on from there
        read_to: Dict[Any, int] = {}
        delay = 1.0
        while True:
            consumer = producer = reading = None
            try:
                ready = ready or await asyncio.to_thread(self._create_topics)
                consumer = AIOKafkaConsumer(
                    self.answer_topic,
                    bootstrap_servers=self.bootstrap_servers,
                    **self.kwargs,
                )
                await consumer.start()
                for partition in consumer.assignment():
                    if partition in read_to:
                        consumer.seek(partition, read_to[partition])
                    else:
                        await consumer.seek_to_end(partition)
                        read_to[partition] = await consumer.position(partition)
                producer = AIOKafkaProducer(
                    bootstrap_servers=self.bootstrap_servers, **self.kwargs
                )
                await producer.start()
                ready, delay = True, 1.0
                logger.info(f"Connected to the decisions topic {self.answer_topic}")
                reading = asyncio.create_task(self._read(consumer, read_to, answer))
                while True:
                    if not unsent:
                        unsent.append(await self._next(requests, reading))
                    while len(unsent) < _MOST_AT_ONCE and not requests.empty():
                        unsent.append(requests.get_nowait())
                    await self._send(producer, unsent, answer)
            except Exception as error:
                logger.error(f"Kafka decisions error: {error}. Retrying in {delay}s")
                await asyncio.sleep(delay)
                delay = next_delay(delay)
            finally:
                if reading is not None:
                    reading.cancel()
                for client in (producer, consumer):
                    if client is not None:
                        try:
                            await client.stop()
                        except Exception as error:
                            logger.warning(f"Kafka decisions: closing failed: {error}")

    async def _send(
        self, producer: Any, unsent: List[Dict[str, Any]], answer: Answer
    ) -> None:
        """Sends requests together, and waits until Kafka has them.

        Args:
            producer: The producer.
            unsent: The requests, in order. Those that Kafka has are taken out.
            answer: Takes the error of a request that is too large, which would fail
                again and hold up those after it.

        Raises:
            Exception: The first error of a request that can be sent again.
        """

        async def send(request: Dict[str, Any]) -> Any:
            return await producer.send(
                self.request_topic,
                json.dumps(request).encode(),
                key=str(request["key"]).encode(),
            )

        results: List[Any] = []
        for request in unsent:
            try:
                results.append(await send(request))
            except MessageSizeTooLargeError as error:
                results.append(error)
            except Exception as error:
                # Those after it would wait for the same broker, or go before it
                results += [error] * (len(unsent) - len(results))
                break
        sent = [result for result in results if not isinstance(result, Exception)]
        ends = iter(await asyncio.gather(*sent, return_exceptions=True))
        kept, first = [], None
        for request, result in zip(unsent, results):
            end = result if isinstance(result, Exception) else next(ends)
            if isinstance(end, MessageSizeTooLargeError):
                answer(request["id"], error=f"the request is too large: {end}")
            elif isinstance(end, BaseException):
                kept.append(request)
                first = first or end
        unsent[:] = kept
        if first is not None:
            raise first

    @staticmethod
    async def _next(
        requests: "asyncio.Queue[Dict[str, Any]]", reading: "asyncio.Task[None]"
    ) -> Dict[str, Any]:
        """The next request, or the error that ended the reading of the answers."""
        waiting = asyncio.ensure_future(requests.get())
        try:
            await asyncio.wait((waiting, reading), return_when=asyncio.FIRST_COMPLETED)
            if waiting.done():
                return waiting.result()
            reading.result()
            raise ConnectionError("the consumer of the answers stopped")
        finally:
            waiting.cancel()

    async def _read(
        self, consumer: AIOKafkaConsumer, read_to: Dict[Any, int], answer: Answer
    ) -> None:
        """Passes on each answer that can be read, and logs one that cannot."""
        from aiokafka import TopicPartition

        async for message in consumer:
            read_to[TopicPartition(message.topic, message.partition)] = (
                message.offset + 1
            )
            try:
                data = json.loads(message.value)
                request_id, value = data["id"], data["value"]
            except (ValueError, KeyError, TypeError) as error:
                logger.warning(
                    "Skipped a message of the decisions topic "
                    f"{self.answer_topic}: it needs an id and a value "
                    f"({type(error).__name__})"
                )
                continue
            answer(str(request_id), value)
