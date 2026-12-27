"""Ranked queues, an item put by hand and the priority of an item taken, low-level API.

Returned parcels wait for room on a shelf of two, the lowest rank first, and a packer
files each into an archive. Buyers wait for boxes, the lowest rank first.
Run it with: python store_items_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicStore,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        # A returned parcel every second on average, and a buyer every 2 s on average
        "returned": DistributionConfig(dist="exponential", rate=1),
        "buyers": DistributionConfig(dist="exponential", rate=0.5),
        # A packer every 4 s, and a delivery of 3 boxes every 5 s
        "packer": DistributionConfig(dist="constant", value=4),
        "deliveries": DistributionConfig(dist="constant", value=5),
    },
    stores={
        "returns": CapacityConfig(current_cap=2, max_cap=2),
        "archive": CapacityConfig(),
    },
    containers={
        "stock": ContainerConfig(current_cap=10, max_cap=10),
        "crates[0]": ContainerConfig(current_cap=5, max_cap=5),
        "crates[1]": ContainerConfig(current_cap=5, max_cap=5),
    },
)


# --8<-- [start:declare]
def build(env):
    return {
        # A shelf of two, served by priority. The puts that wait for room go in rank
        # order, and the latest of equal ranks goes first. So do the gets, the oldest
        # of equal ranks first.
        "returns": DynamicStore(
            env, "Shop", "returns", priority=True, put_ties="lifo", get_ties="fifo"
        ),
        "archive": DynamicStore(env, "Shop", "archive"),
        # The gets and the puts that wait go in rank order, the oldest of equal first
        "stock": DynamicContainer(
            env, "Shop", "stock", get_ties="fifo", put_ties="fifo"
        ),
        # A family of two containers is a list of two
        "crates": [DynamicContainer(env, "Shop", f"crates[{n}]") for n in range(2)],
    }


# --8<-- [end:declare]


# --8<-- [start:items]
def return_parcel(env, shop, key, task_id, rank):
    shelf = shop["returns"]
    # wrap gives the item its priority on the shelf. `rank` is its place in the line.
    item = shelf.wrap({"parcel": task_id, "rank": rank}, rank)
    # put_queue holds the puts that wait for room
    value = {"event_type": "parcel_returned", "waiting": len(shelf.put_queue)}
    yield shelf.put(item, rank=rank)
    env.publish_event(key, value, task="return_parcel", instance=task_id)
    env.stats.task_finished("return_parcel", task_id)


def file_return(env, shop, key, task_id, rank):
    def publish(value):
        env.publish_event(key, value, task="file_return", instance=task_id)

    publish({"status": "queued"})
    env.stats.task_queued("file_return", task_id)
    taken = yield shop["returns"].get(rank=rank)
    publish({"status": "started"})
    env.stats.task_started("file_return", task_id)
    # .item is the whole item, and it goes into the archive as it is
    yield shop["archive"].put(taken.item)
    publish({"event_type": "parcel_filed", "priority": taken.priority})
    env.stats.task_finished("file_return", task_id)


# --8<-- [end:items]


def buy(env, shop, key, task_id, rank):
    def publish(value):
        env.publish_event(key, value, task="buy", instance=task_id)

    publish({"status": "queued"})
    env.stats.task_queued("buy", task_id)
    yield shop["stock"].get(2, rank=rank)
    publish({"status": "started"})
    env.stats.task_started("buy", task_id)
    waiting = len(shop["stock"].get_queue)
    publish({"event_type": "boxes_sold", "waiting": waiting})
    env.stats.task_finished("buy", task_id)


def deliver(env, shop, key, task_id, rank):
    yield shop["stock"].put(3, rank=rank)
    value = {"event_type": "boxes_delivered"}
    env.publish_event(key, value, task="deliver", instance=task_id)
    env.stats.task_finished("deliver", task_id)


def arrivals(env, sampler, shop, name, task):
    """Starts `task` at each arrival of `name`, with a rank from 1 to 3."""
    gap = env.registry.get_config(f"Shop.arrival.{name}")
    # The random sequence that the blueprint draws from
    ranks = sampler.generator(f"arrivals.{name}.attributes.rank")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        rank = int(ranks.integers(1, 4))
        env.process(task(env, shop, f"{name}-{task_id + 1}", task_id, rank))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    shop = build(env)
    return [
        env.process(arrivals(env, sampler, shop, "returned", return_parcel)),
        env.process(arrivals(env, sampler, shop, "buyers", buy)),
        env.process(arrivals(env, sampler, shop, "packer", file_return)),
        env.process(arrivals(env, sampler, shop, "deliveries", deliver)),
    ]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=100)
