"""A SimPy program that runs on desflow's environment: only one line has changed.

One packer, an order every 2 seconds on average, and 1.5 seconds of packing. It prints
the mean wait of an order in each of 3 runs.
Run it with: python simpy_shop.py
"""

import random
import statistics

import simpy

from desflow import DynamicRealtimeEnvironment


class G:
    """Global parameters: read as G.packers, never instantiated."""

    arrival_mean = 2.0  # seconds between orders
    pack_time = 1.5  # seconds to pack an order
    packers = 1
    run_length = 3600  # seconds


class Model:
    """One run of the shop."""

    # --8<-- [start:port]
    def __init__(self, run_number):
        self.env = DynamicRealtimeEnvironment(factor=0)  # was simpy.Environment()
        self.random = random.Random(run_number)
        self.packers = simpy.Resource(self.env, capacity=G.packers)
        self.waits = []

    # --8<-- [end:port]

    def generate_orders(self):
        while True:
            self.env.process(self.pack_order())
            yield self.env.timeout(self.random.expovariate(1 / G.arrival_mean))

    def pack_order(self):
        arrived = self.env.now
        with self.packers.request() as request:
            yield request
            self.waits.append(self.env.now - arrived)
            yield self.env.timeout(G.pack_time)

    def run(self):
        self.env.process(self.generate_orders())
        self.env.run(until=G.run_length)
        return statistics.mean(self.waits)


if __name__ == "__main__":
    for run_number in range(3):
        print(f"run {run_number}: mean wait {Model(run_number).run():.2f} s")
