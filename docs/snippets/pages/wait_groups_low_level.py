"""The wait groups of wait_groups.yaml and wait_when.yaml, low-level.

Each function is the wait of one task. The script runs them one after the other and
checks when each goes on.
"""

from simpy.events import Condition

from desflow import (
    CapacityConfig,
    ContainerConfig,
    DynamicContainer,
    DynamicRealtimeEnvironment,
    DynamicResource,
    DynamicStore,
    SimParameter,
)

env = DynamicRealtimeEnvironment(factor=0)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        containers={"boxes": ContainerConfig(current_cap=50, max_cap=50, level=2)},
        stores={"shelf": CapacityConfig(current_cap=100, max_cap=100)},
    )
)
packers = DynamicResource(env, "Shop", "packers")
boxes = DynamicContainer(env, "Shop", "boxes")
shelf = DynamicStore(env, "Shop", "shelf")


# --8<-- [start:nested]
def ship(env):
    """Go on once the invoice is printed and either two boxes are taken or 5 seconds
    pass."""
    invoice = env.timeout(4)
    taken = boxes.get(2)
    limit = env.timeout(5)
    yield (taken | limit) & invoice
    if not taken.triggered:
        taken.cancel()  # or the order would still take two boxes later


# --8<-- [end:nested]


# --8<-- [start:at-least]
def approve(env):
    """Go on once two of the three checks have answered."""
    checks = [env.timeout(1), env.timeout(3), env.timeout(6)]
    yield Condition(env, lambda events, count: count >= 2, checks)


# --8<-- [end:at-least]


# --8<-- [start:when]
def approve_with_stock(env):
    """Go on with two answers, the stock among them."""
    stock, payment, address = env.timeout(1), env.timeout(3), env.timeout(6)

    def enough(events, count):
        return count >= 2 and stock.processed

    yield Condition(env, enough, [stock, payment, address])


# --8<-- [end:when]


# --8<-- [start:request]
def pack(env):
    """A packer, or give up after 30 seconds; a packer won is held through packing."""
    with packers.request(priority=1, preempt=False) as unit:
        result = yield unit | env.timeout(30)
        if unit not in result:
            unit.cancel()  # or it would still get a packer during the packing
        yield env.timeout(3)  # the packing, with a packer or without one
    # Leaving the block gives the packer back


# --8<-- [end:request]


# --8<-- [start:get]
def reserve(env):
    """Two boxes, or go on without them after 5 seconds."""
    taken = boxes.get(2)
    yield taken | env.timeout(5)
    if not taken.triggered:
        taken.cancel()


# --8<-- [end:get]


# --8<-- [start:put]
def file(env):
    """Put the order on the shelf, waiting while the shelf is full."""
    yield shelf.put({"event_type": "closed"})


# --8<-- [end:put]


# --8<-- [start:child]
def label_box(env, box):
    """Labels one box; its number is an argument."""
    yield env.timeout(3)
    return {"event_type": "box_labelled", "box": box}


def sort(env):
    """Wait for the label of box 7, for 30 seconds at most."""
    child = env.process(label_box(env, box=7))
    yield child | env.timeout(30)
    if child.triggered:
        print(child.value)  # {'event_type': 'box_labelled', 'box': 7}


# --8<-- [end:child]


# --8<-- [start:share]
def weigh(env, args):
    yield env.timeout(20)
    args["weight"] = 3


def price(env, args):
    yield env.timeout(30)
    args["amount"] = 45


def check_order(env):
    """Both children write into one dictionary, which the order reads after them."""
    args = {}
    yield env.process(weigh(env, args)) & env.process(price(env, args))
    print({"event_type": "packed", **args})


# --8<-- [end:share]


# --8<-- [start:spawn]
def deliver(env):
    yield env.timeout(20)


deliveries = []


def packed(env):
    """Two deliveries start for each packed order, and nobody waits for them."""
    yield env.timeout(3)  # the packing
    deliveries.extend(env.process(deliver(env)) for _ in range(2))


# --8<-- [end:spawn]


# --8<-- [start:running]
def close(env):
    """Wait until every delivery that still runs has ended."""
    yield env.all_of([one for one in deliveries if one.is_alive])


# --8<-- [end:running]

if __name__ == "__main__":
    for wait, lasts in [
        (ship, 4),  # the first two boxes are there at once, so the invoice decides
        (approve, 3),
        (approve_with_stock, 3),
        (pack, 3),
        (reserve, 5),  # no box is left
        (file, 0),
        (sort, 3),
        (check_order, 30),
        (packed, 3),
        (close, 20),
    ]:
        start = env.now
        env.run(until=env.process(wait(env)))
        assert env.now - start == lasts, wait.__name__
    env.teardown()
