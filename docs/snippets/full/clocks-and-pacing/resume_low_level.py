"""Goes on after a pause without catching up the time that the pause took.

Run it with: python resume_low_level.py
"""

import time

from desflow import DistributionConfig, DynamicRealtimeEnvironment, Sampler


def orders(env, sampler):
    gap = DistributionConfig(dist="exponential", rate=0.5)
    while True:
        yield env.timeout(sampler.sample(gap))


# A hundred times faster than real time: a minute takes 0.6 seconds
env = DynamicRealtimeEnvironment(factor=0.01, strict=False)
env.process(orders(env, Sampler(seed=42)))

# --8<-- [start:resume]
env.run(until=30)
time.sleep(1)  # a pause, such as a stop in a debugger
env.resume_pacing()  # from here, factor real seconds per simulated second
env.run(until=60)
# --8<-- [end:resume]
env.teardown()
print(f"ended at {env.now}")
