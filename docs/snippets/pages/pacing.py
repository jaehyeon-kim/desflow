"""The clock settings of the Time and Pacing page.

tests/docs runs this file. Every run in it is unpaced or very short, so it finishes
in under a second.
"""

from datetime import datetime, timedelta, timezone

from desflow import DynamicRealtimeEnvironment, Segment, SimulationContext, Stop

# --8<-- [start:logical-start]
app = SimulationContext(
    sim_id="Shop",
    factor=0.0,
    logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),  # a week
)
# --8<-- [end:logical-start]

# --8<-- [start:factor]
live = DynamicRealtimeEnvironment(factor=1.0)  # 1 simulated second takes 1 real second
twice_as_fast = DynamicRealtimeEnvironment(factor=0.5)  # takes half a real second
unpaced = DynamicRealtimeEnvironment(factor=0.0)  # takes no real time at all
# --8<-- [end:factor]

# --8<-- [start:go-live]
go_live_at = datetime.now(timezone.utc)

env = DynamicRealtimeEnvironment(
    factor=0.0,  # until go_live_at
    logical_start_time=go_live_at - timedelta(days=7),
    go_live_at=go_live_at,  # from here, 1 simulated second per real second
)
# --8<-- [end:go-live]

# --8<-- [start:timezone]
# Timestamps in Melbourne time, with their offset: 2026-10-03T12:00:00.000+10:00
melbourne = SimulationContext(
    sim_id="Shop",
    factor=0.0,
    timezone="Australia/Melbourne",
    logical_start_time=datetime(2026, 10, 3, 12, 0),  # read in Melbourne time
)
# --8<-- [end:timezone]
# --8<-- [start:low-level-timezone]
zoned = DynamicRealtimeEnvironment(
    factor=0.0,
    timezone="Australia/Melbourne",
    logical_start_time=datetime(2026, 10, 3, 12, 0),
)
print(zoned.start_datetime)  # 2026-10-03 12:00:00+10:00
# --8<-- [end:low-level-timezone]
# 24 simulation hours later, after the clocks went forward an hour
assert zoned._get_iso_timestamp(zoned.start_datetime, 86_400) == (
    "2026-10-04T13:00:00.000+11:00"
)
assert str(zoned.start_datetime) == "2026-10-03 12:00:00+10:00"

# --8<-- [start:lag]
# system.simulation.lag_seconds every 10 simulation seconds; 0 turns it off
paced = SimulationContext(sim_id="Shop", factor=1.0, lag_interval="10 s")
# --8<-- [end:lag]
# --8<-- [start:low-level-lag]
# The low-level API sets it with the sinks; the default "auto" is off at factor 0
# env.setup_egress(sinks, lag_monitor_interval=10)
# --8<-- [end:low-level-lag]
assert paced.lag_interval == 10

# --8<-- [start:warmup]
# No sink receives a record stamped before 10 minutes, and the statistics restart then
measured = SimulationContext(sim_id="Shop", factor=0.0, warmup="10 min")
# In the low-level API, the warm-up is set with the sinks:
# env.setup_egress(sinks, warmup=600)
# --8<-- [end:warmup]

# --8<-- [start:initial-time]
# The clock starts at 8 hours: event times, sim_ts and until all read it
shift = SimulationContext(sim_id="Shop", factor=0.0, initial_time="8 h")
# --8<-- [end:initial-time]
# --8<-- [start:low-level-initial-time]
# The clock starts at 8 hours, in seconds, as in SimPy's Environment(initial_time=)
morning = DynamicRealtimeEnvironment(factor=0.0, initial_time=8 * 3600)
# --8<-- [end:low-level-initial-time]
assert shift.initial_time == morning.now == 28800

# --8<-- [start:run-length]
app.add_resource("packers", current_cap=1, max_cap=1)
app.run(until="1 week")  # 604,800 simulation seconds; a number is seconds too
# --8<-- [end:run-length]

assert measured.warmup == 600

for e in (live, twice_as_fast, unpaced, env, zoned):
    e.teardown()


# --8<-- [start:same-time]
ties = DynamicRealtimeEnvironment(factor=0.0)
packed = []


def pack(name, seconds):
    yield ties.timeout(seconds)
    packed.append(name)


ties.process(pack("first", 5))
ties.process(pack("second", 5))  # due at the same time: runs after "first"
ties.process(pack("at the horizon", 10))
ties.run(until=10)
print(packed)  # ['first', 'second']: nothing due at 10 runs
# --8<-- [end:same-time]

assert packed == ["first", "second"]
assert ties.now == 10
ties.teardown()


# --8<-- [start:step]
def every_ten(context):
    while True:
        yield context.env.timeout(10)


stepped = SimulationContext(sim_id="Shop", factor=0.0).add_process(every_ten)
stepped.start()  # builds everything run() builds; the clock is still at 0
while stepped.peek() < 30:  # the time of the next event
    stepped.step()  # processes the next model event, after desflow's own events due before it
print(f"stopped before {stepped.peek()} at {stepped.env.now}")
stepped.close()  # the teardown run() does at its end
# --8<-- [end:step]
assert stepped.env.now == 20 and stepped.peek() == 30


# --8<-- [start:strict]
# A paced run is strict unless it says otherwise; false lets a live run go on when a
# slow sink makes it fall behind the wall clock
tolerant = SimulationContext(sim_id="Shop", factor=1.0, strict=False)
# --8<-- [end:strict]
# --8<-- [start:low-level-strict]
# Left unset, strict is true at a factor above 0 and false at factor 0, as SimPy's
# RealtimeEnvironment would raise at the first step of an unpaced script
raising = DynamicRealtimeEnvironment(factor=1.0)
unpaced_strict = DynamicRealtimeEnvironment(factor=0.0)
low_level_tolerant = DynamicRealtimeEnvironment(factor=1.0, strict=False)
# --8<-- [end:low-level-strict]
assert SimulationContext(sim_id="Shop", factor=1.0).strict is None
assert not tolerant.strict and not low_level_tolerant.strict
assert raising.strict and not unpaced_strict.strict
for e in (raising, unpaced_strict, low_level_tolerant):
    e.teardown()

# --8<-- [start:resume-pacing]
paused = DynamicRealtimeEnvironment(factor=0.01, strict=False)  # 1.0 follows the clock
paused.run(until=10)
# ... a pause, such as a stop in a debugger: the wall clock is now ahead of the run
paused.resume_pacing()  # from here, factor real seconds per simulation second
paused.run(until=20)
# --8<-- [end:resume-pacing]
assert paused.now == 20
paused.teardown()


# --8<-- [start:segments]
def pulse(context):
    while True:
        yield context.env.timeout(10)


segmented = SimulationContext(sim_id="Shop", factor=0.0).add_process(pulse)
segmented.start(until=60)
try:
    segmented.advance(25)  # to 25; the events at 25 wait for the next call
    segmented.advance("40 s")  # a duration is seconds from the start, not from now
    segmented.flush()  # waits until every sink has written the records so far
    print(f"paused at {segmented.env.now}")
    segmented.finish()  # on to start()'s until, 60, and closes
finally:
    segmented.close()  # after an error the sinks are still open; else it does nothing
# --8<-- [end:segments]
assert segmented.env.now == 60


# --8<-- [start:run-segments]
shop = SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
shop.add_resource("packers", current_cap=1)
shop.add_service("packing", dist="constant", value=40)
shop.add_arrival("orders", dist="exponential", rate=0.05, spawn="pack_order")


@shop.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


@shop.task()
def look(task_id):
    """An order of this task reads the model where a segment stops."""
    return {
        "event_type": "queue_read",
        "waiting": len(shop.get_resource("packers").queue),
    }


shop.run(
    until="3 min",
    segments=[
        Segment(until="1 min", look="look"),
        Segment(stop=Stop(condition="queue.packers >= 4"), look="look", sync=True),
        Segment(),  # no end of its own: runs to the end of the run
    ],
)
# --8<-- [end:run-segments]


def steps():
    """The run that reports each step."""
    # --8<-- [start:run-steps]
    stepper = SimulationContext(sim_id="Shop", factor=0.0)
    stepper.add_arrival("orders", dist="constant", value=20, spawn="pack_order")

    @stepper.task()
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    # system.simulation.step after each model event, and env.sync() as the run starts
    stepper.run(until="1 min", steps=True, sync=True)
    # --8<-- [end:run-steps]


steps()
