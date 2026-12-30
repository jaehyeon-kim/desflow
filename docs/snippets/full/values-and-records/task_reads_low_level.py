"""Tasks that read earlier records to set how long they take, low-level API.

Run it with: python task_reads_low_level.py
"""

import itertools
from collections import defaultdict

from desflow import ConsoleEgress, DistributionConfig, SimParameter, SimulationContext

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
)


class Shop:
    """The tasks of an order, and the records that they read."""

    def __init__(self, env, sampler):
        self.env = env
        self.sampler = sampler
        self.numbers = defaultdict(itertools.count)  # one count for each task
        self.weights = []  # of every packing, the newest last
        self.took = 2  # what the last settling took, and 2 s for the first

    def draw(self, name, low, high):
        """A number with one decimal, from a random sequence of its own."""
        return round(self.sampler.generator(f"tasks.{name}").uniform(low, high), 1)

    def task(self, name, key, seconds):
        """Starts a task and waits for its end. Returns what publishes its record."""
        env, task_id = self.env, next(self.numbers[name])
        env.publish_event(key, {"status": "started"}, task=name, instance=task_id)
        env.stats.task_started(name, task_id)
        yield env.timeout(seconds)

        def finish(value):
            env.publish_event(key, value, task=name, instance=task_id)
            env.stats.task_finished(name, task_id)

        return finish

    # --8<-- [start:reads]
    def two_past_weights(self):
        """Two different packings: 8 times in 10 from the oldest fifth of the rows."""
        draws = self.sampler.generator("tasks.inspect.service_time.names.weights.value")
        size, chosen = len(self.weights), []
        fifth = round(size / 5)
        while len(chosen) < 2:
            oldest = draws.choice(2, p=[0.8, 0.2]) == 0
            if oldest and fifth > 0:
                index = draws.integers(fifth)
            else:
                index = fifth + draws.integers(size - fifth)
            if index not in chosen:
                chosen.append(index)
        return [self.weights[index] for index in chosen]

    def order(self, key):
        finish = yield from self.task("pack", key, self.draw("pack.service_time", 1, 2))
        weight = self.draw("pack.payload.weight", 1.2, 5)
        customers = self.sampler.generator("tasks.pack.payload.customer_id")
        finish({"weight": weight, "customer_id": int(customers.integers(1, 4))})
        self.weights.append(weight)

        # The total weight of the last 5 packings over 2 kg, as seconds
        heavy = [weight for weight in self.weights if weight > 2][-5:]
        finish = yield from self.task("deliver", key, sum(heavy))
        finish({"event_type": "delivered"})

        # The newest weight, which is also the newest one of its customer
        finish = yield from self.task("restock", key, self.weights[-1])
        finish({"event_type": "restocked"})

        finish = yield from self.task("inspect", key, sum(self.two_past_weights()))
        finish({"event_type": "inspected"})

        # As long as the last settling took
        finish = yield from self.task("settle", key, self.took)
        took = self.took = self.draw("settle.payload.took", 1, 3)
        finish({"took": took})

        # As long as the settling that came before took
        finish = yield from self.task("finish", key, took)
        finish({"event_type": "finished"})

    # --8<-- [end:reads]


def orders(env, sampler, shop):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        if number > 3:  # three orders are there at the start
            yield env.timeout(sampler.sample(gap))
        env.process(shop.order(f"orders-{number}"))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    return [env.process(orders(env, sampler, Shop(env, sampler)))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=100)
