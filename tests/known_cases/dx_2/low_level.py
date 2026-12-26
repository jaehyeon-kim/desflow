"""DX-2: A lane that gives back the newest cart.

Low-level form: plain SimPy on a `DynamicRealtimeEnvironment`, which publishes each
record with `publish_event`.
"""

from desflow import DynamicRealtimeEnvironment
import simpy
import simpy.rt

PROCS: dict = {}  # entity key -> its process
UNTIL = 40


def arrival(
    env, name, make, initial=0, gap=None, max_events=None, first=None, keyfn=None
):
    """Starts `initial` entities now, in order, then one every `gap`, the first
    `first` after the start. `make(key)` returns the process of the entity `key`."""
    count = [0]

    def key():
        count[0] += 1
        return f"{name}-{count[0]}" if keyfn is None else keyfn()

    def begin(label):
        PROCS[label] = env.process(make(label))

    for _ in range(initial):
        begin(key())
    if gap is not None:

        def source():
            made = 0
            if first is not None and first > 0:
                yield env.timeout(first)
            while max_events is None or made < max_events:
                if not (first is not None and made == 0):
                    yield env.timeout(gap() if callable(gap) else gap)
                made += 1
                begin(key())

        env.process(source())


def build(env: DynamicRealtimeEnvironment) -> None:
    PROCS.clear()

    def L(key, task, payload):
        env.publish_event(key, payload, task=task)

    lane = simpy.PriorityStore(env, capacity=2)
    filler = simpy.Container(env, capacity=100)
    parked = [0]
    changed = [env.event()]

    def poke():
        ev = changed[0]
        changed[0] = env.event()
        ev.succeed()

    def number(kind):

        def f(k):
            seq = parked[0] + 1
            parked[0] = parked[0] + 1
            pr = simpy.PriorityItem(-seq, {"event_type": "cart_parked", "kind": kind})
            g = lane.put(pr)
            if not g.triggered:
                poke()
            yield g
            L(k, "park", {"event_type": "cart_parked", "kind": kind})
            poke()

        return f

    def load(k):
        L(k, "load", {"status": "queued"})
        it = yield lane.get()
        L(k, "load", {"status": "started"})
        poke()
        L(k, "load", {"event_type": "cart_loaded", "cart": it.item})

    def refill(k):
        if filler.level + 40 <= 100:
            filler.put(40)
            L(k, "refill", {"event_type": "refill_started"})
        else:
            L(k, "refill", {"event_type": "refill_started"})
        yield env.timeout(0)

    def call_help(k):
        L(k, "call_help", {"status": "queued"})
        L(k, "call_help", {"status": "started"})
        e = env.event()
        if len(lane.put_queue) >= 1:
            e.succeed()
        yield e
        while not len(lane.put_queue) >= 1:
            yield changed[0]
        L(k, "call_help", {"event_type": "second_lane_opened"})

    arrival(env, "express_carts", number("express"), gap=3)
    arrival(env, "standard_carts", number("standard"), gap=5)
    arrival(env, "crew", load, gap=7)
    arrival(env, "suppliers", refill, gap=4)
    arrival(env, "helpers", call_help, gap=15)
