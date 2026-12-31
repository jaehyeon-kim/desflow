"""Runs That Share Data, low-level API: four runs of one shop.

A review gives a customer a status, each order reads the newest status of its customer and
takes one item from the stock, and every run sees the statuses and the stock of all runs.
OUT is the folder of the files. Run it with
`desflow run runs_in_step_low_level.py --until "10 days"`.
"""

import os

from desflow import (
    DistributionConfig,
    LowLevelModel,
    ParquetStorageEgress,
    SimParameter,
    Split,
    part,
)

OUT = os.getenv("OUT", "step_output")
CUSTOMERS = 1000
STATUSES = ["bronze", "silver", "gold"]


# --8<-- [start:model]
def shop(env, sampler):
    """The shop of one run. The statuses and the stock are variables, so desflow sees each
    change and gives it to the other runs."""
    registry = env.registry
    registry.register_sim_parameter(
        SimParameter(sim_id="Shop", variables={"status": {}, "stock": 1_000_000})
    )
    env.setup_egress(
        [ParquetStorageEgress(default_path=f"{OUT}/records.parquet")], batch_size=10000
    )
    # This run makes every 4th review and order, counted from its own number
    index, runs = part()
    review_gap = DistributionConfig(dist="exponential", rate=0.05 / runs)
    order_gap = DistributionConfig(dist="exponential", rate=0.95 / runs)
    # Random numbers of their own, which follow from the seed of the run
    draws = sampler.generator("customers and statuses")

    def reviews():
        number = index
        while True:
            yield env.timeout(sampler.sample(review_gap))
            customer = str(1 + int(draws.random() * CUSTOMERS))
            status = STATUSES[int(draws.random() * len(STATUSES))]
            registry.change("Shop.variables.status", status, key=customer)
            review = {"customer_id": customer, "status": status}
            env.publish_event(f"reviews-{number + 1}", review, "review", number)
            number += runs

    def orders():
        number = index
        while True:
            yield env.timeout(sampler.sample(order_gap))
            customer = str(1 + int(draws.random() * CUSTOMERS))
            known = registry.get("Shop.variables.status").value
            stock = registry.get("Shop.variables.stock").value
            registry.update("Shop.variables.stock", stock - 1)
            order = {
                "order_id": number + 1,
                "customer_id": customer,
                "status": known.get(customer, "new"),
            }
            env.publish_event(f"orders-{number + 1}", order, "place_order", number)
            number += runs

    return [env.process(reviews()), env.process(orders())]


# --8<-- [end:model]


# --8<-- [start:split]
model = LowLevelModel(
    shop,
    sim_id="Shop",
    split=Split(
        runs=4,
        # A run sees the changes of the others after each simulated hour
        window="1 hour",
        # The newest status of a customer holds, whichever run gave it
        share=["variables.status"],
        # The orders of all runs are taken from one stock
        add=["variables.stock"],
    ),
)
# --8<-- [end:split]
