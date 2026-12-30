"""A shop where a function outside the model reviews each order before it is packed.

The Low-level form of review_orders.yaml. Run it with: python review_orders_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    PythonDecisions,
    Sampler,
    SimParameter,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.05)},
    service={"pack": DistributionConfig(dist="lognormal", mean=20, std=5)},
    resources={
        "reviewers": CapacityConfig(current_cap=2, max_cap=5),
        "packers": CapacityConfig(current_cap=2, max_cap=5),
    },
)


def review(request):
    """Rejects an order above 400."""
    return "reject" if request["send"]["amount"] > 400 else "accept"


def order(env, sampler, reviewers, packers, number, amount, packed):
    """One order: reviewed, and packed when it is accepted."""
    key = f"orders-{number + 1}"

    def publish(task, value, instance=number):
        env.publish_event(key, value, task=task, instance=instance)

    publish("review_order", {"status": "queued"})
    with reviewers.request() as request:
        yield request
        publish("review_order", {"status": "started"})
        # --8<-- [start:decide]
        # The reviewer is busy until the answer is there
        verdict = yield env.decide(
            "reviewer",
            {"amount": amount},
            key=key,
            task="review_order",
            instance=number,
            timeout=60,
            default="accept",
        )
        yield env.timeout(5)
        # --8<-- [end:decide]
        reviewed = {"event_type": "order_reviewed", "amount": amount}
        publish("review_order", {**reviewed, "verdict": verdict})
    if verdict != "accept":
        return
    path_id = "Shop.service.pack"
    instance = next(packed)  # the accepted orders have a count of their own
    packing = {"path_id": path_id, "sim_id": "Shop", "service": "pack"}
    publish("pack_order", {**packing, "status": "queued"}, instance)
    with packers.request() as request:
        yield request
        publish("pack_order", {**packing, "status": "started"}, instance)
        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
        publish("pack_order", {"event_type": "order_packed"}, instance)


def orders(env, sampler, reviewers, packers):
    """Twenty orders, each with an amount."""
    amounts = sampler.generator("arrivals.orders.attributes.amount")
    packed = itertools.count()
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in range(20):
        yield env.timeout(sampler.sample(gap))
        amount = round(float(amounts.uniform(5, 500)), 2)
        env.process(order(env, sampler, reviewers, packers, number, amount, packed))


def run(source):
    """The shop, reviewed by `source`."""
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress(
        [ConsoleEgress(format="json")],
        predicates=[lambda record: record["stream_type"] == "event"],
    )
    # --8<-- [start:sources]
    env.setup_decisions({"reviewer": source})  # such as PythonDecisions(review)
    # --8<-- [end:sources]
    reviewers = DynamicResource(env, "Shop", "reviewers")
    packers = DynamicResource(env, "Shop", "packers")
    env.process(orders(env, Sampler(seed=42), reviewers, packers))
    try:
        env.run()
    finally:
        env.teardown()


if __name__ == "__main__":
    run(PythonDecisions(review))
