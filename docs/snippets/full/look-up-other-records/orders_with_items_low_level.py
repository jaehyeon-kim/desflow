"""Orders with one to five items each: the items are records of their own, and the total
of an order is the sum of its items. The low-level form of orders_with_items.yaml, with
random numbers of its own. Run it with: python orders_with_items_low_level.py
"""

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    JsonlStorageEgress,
    Sampler,
)


# --8<-- [start:items]
def order(env, order_id, stream):
    total = 0.0
    # One to five items; each is a record of its own
    for line in range(1, stream.integers(1, 5, endpoint=True) + 1):
        amount = round(stream.uniform(5, 200), 2)
        total += amount
        item = {"order_id": order_id, "line": line, "amount": amount}
        env.publish_event(f"orders-{order_id}", item, task="order_item")
    whole = {"order_id": order_id, "total": round(total, 2)}
    env.publish_event(f"orders-{order_id}", whole, task="order")


def orders(env, sampler):
    gap = DistributionConfig(dist="exponential", rate=1)
    stream = sampler.generator("orders")
    for order_id in range(1, 101):
        yield env.timeout(sampler.sample(gap))
        order(env, order_id, stream)


# --8<-- [end:items]


def of_task(task):
    return lambda record: record.get("task") == task


if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress(
        [
            JsonlStorageEgress(default_path="data/orders.jsonl"),
            JsonlStorageEgress(default_path="data/items.jsonl"),
        ],
        predicates=[of_task("order"), of_task("order_item")],
        envelopes=[False, False],  # the rows alone, without sim_ts, key and task
    )
    env.process(orders(env, Sampler(seed=42)))
    env.run()
    env.teardown()
