"""Listen Without Waiting, and Make a Signal Fail: at 10 seconds the shop closes and boxes
are missing. At 20 seconds it opens again, and the parked orders of VIP customers go on.

Run it with: python stock_count.py
"""

from desflow import ConsoleEgress, Fire, Listen, On, Resume, SimulationContext, Wait
from desflow.values import generator

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_egress(ConsoleEgress(format="json"))

# --8<-- [start:signals]
app.add_signal("closing", once=True)
app.add_signal("stock_count", once=True)
app.add_signal("reminder", once=True)
# Every failure of this signal is defused, so none of them stops the run
app.add_signal("logged", once=True, defused=True)
# A family of signals: one for each lane, numbered 0 to 2
app.add_signal("lane", family=True, members=3)
# --8<-- [end:signals]

app.add_arrival("closers", "constant", value=10, spawn="close", max_events=1)
app.add_arrival("reopeners", "constant", value=20, spawn="reopen", max_events=1)
app.add_arrival("watchers", gap=float("inf"), initial=1, spawn="watch")
app.add_arrival("rush", "constant", value=5, active=False, spawn="tick")
app.add_arrival(
    "web_orders",
    "constant",
    value=4,
    spawn="parked",
    attributes={"vip": generator({"gen": "boolean", "p": 0.8})},
)


# --8<-- [start:actions]
@app.task(
    signal="closing",
    on=[
        # Fail the stock_count signal with a reason; waiters receive the failure, and
        # a failure that nobody waits for is defused, so it does not stop the run
        On(
            fire=Fire(
                signal="stock_count",
                fail=True,
                defused=True,
                value="5 boxes missing",
            )
        ),
        # Run this entry only when the condition holds
        On(
            when="t >= 10",
            fire=Fire(
                signal="reminder",
                value="last parcels",
                priority=2,
                after=3,
            ),
        ),
    ],
)
def close(task_id):
    return {"event_type": "closed"}


# --8<-- [end:actions]


# --8<-- [start:listen]
@app.task(
    # Adds a callback to the next firing of closing, before the task waits
    listen=Listen(
        signal="closing",
        on=[On(fire=Fire(signal="logged", value="closing seen"))],
    ),
    wait=Wait(signal="closing"),
)
def watch(task_id):
    return {"event_type": "watched"}


# --8<-- [end:listen]


@app.task(wait=Wait(suspend=True))
def parked(task_id):
    return {"event_type": "woken"}


@app.task()
def tick(task_id):
    return {"event_type": "ticked"}


# --8<-- [start:toggle]
@app.task(
    on=[
        # Turn the rush source on, turn the web source off, and wake the parked
        # orders of vip customers
        On(activate="rush"),
        On(deactivate="web_orders"),
        On(resume=Resume(task="parked", where="attr.vip")),
    ]
)
def reopen(task_id):
    return {"event_type": "reopened"}


# --8<-- [end:toggle]

if __name__ == "__main__":
    app.run(until="30 s")
