import asyncio
import queue
import pytest
import redis as redis_sync
import redis.asyncio as redis
import orjson

from desflow.connectors.egress.redis import RedisEgress
from desflow.connectors.ingress.redis import RedisIngress

pytestmark = [pytest.mark.integration, pytest.mark.services]


@pytest.mark.asyncio
async def test_redis_integration(redis_container):
    url = redis_container
    client = redis.from_url(url)
    await client.delete("test_stream")  # a server that stays up keeps the last run's

    # 1. Test Egress
    egress_queue = queue.Queue()
    egress = RedisEgress(url=url, stream_name="test_stream")
    egress_task = asyncio.create_task(egress.run(egress_queue))

    test_data = [{"__stream__": "test_stream", "event_id": 1, "value": "test"}]
    egress_queue.put(test_data)

    # Wait a bit for egress to process
    await asyncio.sleep(2)

    # Verify via direct client
    streams = await client.xread({"test_stream": "0-0"})
    assert len(streams) > 0
    assert len(streams[0][1]) == 1

    payload = streams[0][1][0][1][b"payload"]
    parsed = orjson.loads(payload)
    assert parsed["event_id"] == 1

    egress_task.cancel()
    try:
        await egress_task
    except asyncio.CancelledError:
        pass

    # 2. Test Ingress
    update_queue = queue.Queue()
    ingress = RedisIngress(url=url, channel_name="test_params", poll_interval=0.1)
    ingress_task = asyncio.create_task(ingress.run(update_queue))

    # Wait for subscription
    await asyncio.sleep(1)

    # Publish data
    publish_data = {"path": "test.path", "value": 42}
    await client.publish("test_params", orjson.dumps(publish_data))

    # Wait for ingress to process
    await asyncio.sleep(1)

    assert not update_queue.empty()
    path, value = update_queue.get_nowait()
    assert path == "test.path"
    assert value == 42

    ingress_task.cancel()
    try:
        await ingress_task
    except asyncio.CancelledError:
        pass

    await client.aclose()


@pytest.mark.asyncio
async def test_a_null_stream_goes_to_the_default_stream_on_every_run(redis_container):
    """A record whose `__stream__` is null or empty is added to the sink's own
    stream, and the second run of one sink makes a client of its own event loop."""
    url = redis_container
    client = redis.from_url(url)
    await client.delete("it_default_stream", "it_other_stream")
    egress = RedisEgress(url=url, stream_name="it_default_stream")
    batch = [
        {"__stream__": None, "n": 1},
        {"__stream__": "", "n": 2},
        {"__stream__": "it_other_stream", "n": 3},
    ]

    async def one_run():
        q = queue.Queue()
        q.put(batch)
        task = asyncio.create_task(egress.run(q))
        await asyncio.sleep(1.5)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    await asyncio.to_thread(asyncio.run, one_run())
    await asyncio.to_thread(asyncio.run, one_run())
    default = await client.xrange("it_default_stream")
    other = await client.xrange("it_other_stream")
    await client.aclose()
    assert len(default) == 4, len(default)
    assert len(other) == 2, len(other)


def test_messages_of_a_channel_start_entities(redis_container):
    """Each message published to the channel starts one entity of the arrival."""
    from desflow import SimulationContext

    context = SimulationContext(sim_id="Shop", factor=0.05, strict=False)
    context.add_arrival_stream("orders")
    context.add_ingress(
        RedisIngress(redis_container, "it_orders", poll_interval=0.05, arrival="orders")
    )
    context.start(until=600)
    env, taken = context.env, []
    client = redis_sync.from_url(redis_container)

    def shop():
        # The channel keeps nothing, so the first message waits for the subscription
        while not client.pubsub_numsub("it_orders")[0][1]:
            yield env.timeout(1)
        for number in range(3):
            client.publish("it_orders", orjson.dumps({"number": number}))
        while len(taken) < 3:
            entity = yield context.wait_for_arrival("orders")
            taken.append((entity.key, entity.attributes))

    context.advance(env.process(shop()))
    context.close()
    client.close()
    assert taken == [(f"orders-{n + 1}", {"number": n}) for n in range(3)]
