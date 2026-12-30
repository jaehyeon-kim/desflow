"""The order of events that are due at the same time.

Run it with: python same_time.py
"""

from desflow import DynamicRealtimeEnvironment

# --8<-- [start:same-time]
env = DynamicRealtimeEnvironment(factor=0)
packed = []


def pack(name, seconds):
    yield env.timeout(seconds)
    packed.append(name)


env.process(pack("first", 5))
env.process(pack("second", 5))  # due at the same time: runs after "first"
env.process(pack("at the end", 10))
env.run(until=10)
print(packed)  # ['first', 'second']: nothing due at 10 runs
# --8<-- [end:same-time]
env.teardown()
