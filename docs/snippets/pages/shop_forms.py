"""Small parts of a shop in the builder, which several pages show.

Each function adds one part to a shop of its own, and the script runs them all.
"""

from datetime import datetime, timedelta, timezone

from desflow import (
    Decide,
    InMemoryEgress,
    PreemptRule,
    QueueOrder,
    Release,
    Request,
    SimulationContext,
    TaskFailed,
    Wait,
)
from desflow.values import Template, generator


def shop() -> SimulationContext:
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_egress(InMemoryEgress())


def queue_order(app):
    # --8<-- [start:queue]
    # The newest order is served first
    app.add_resource("packers", current_cap=1, queue="lifo")
    # --8<-- [end:queue]


def limits(app):
    # --8<-- [start:limits]
    # No capacity: one unit. At most 3 requests wait; a fourth is refused
    app.add_resource("packers", queue_limit=3)
    # No limit: every request is granted at once
    app.add_resource("benches", current_cap=float("inf"))
    # --8<-- [end:limits]


def capacity(app):
    app.add_resource("packers", current_cap=5, max_cap=5)
    # --8<-- [start:capacity]
    # Two packers from 5 seconds on
    app.add_step(5, path="Shop.resources.packers.current_cap", value=2)
    # --8<-- [end:capacity]


def no_preempt(app):
    app.add_resource("packers", current_cap=1, queue="priority", preempt=True)
    app.add_service("packing", dist="constant", value=2)
    app.add_arrival("gifts", dist="constant", value=3, spawn="pack_gift")

    # --8<-- [start:no-preempt]
    # Served before any regular order that waits, but waits for the packer to be free
    @app.task(service_id="packing", resource_id="packers", priority=0, preempt=False)
    def pack_gift(task_id):
        return {"event_type": "gift_packed"}

    # --8<-- [end:no-preempt]


def rank(app):
    # --8<-- [start:rank]
    app.add_resource(
        "packers",
        current_cap=1,
        max_cap=3,
        # The line is ranked by an expression read as each request joins; the lowest
        # rank is served first, and equal ranks are served the latest first
        queue=QueueOrder(rank="attr.tier", ties="lifo"),
        # A request takes a unit only from a holder whose rank is 2 or more above its own
        preempt=PreemptRule(
            when="holder.rank - request.rank >= 2", victim="holder.rank"
        ),
    )
    # --8<-- [end:rank]
    app.add_service("packing", dist="constant", value=4)
    app.add_arrival(
        "orders",
        dist="constant",
        value=3,
        spawn="pack",
        attributes={"tier": generator({"gen": "integer", "bounds": [1, 4]})},
    )

    # --8<-- [start:read]
    # held(r) lists the units in use and waiting(r) the requests in line, each with its
    # entity, rank and time
    record = Template(
        {
            "in_use": {"gen": "expr", "expr": "len(held(packers))"},
            "waiting": {"gen": "expr", "expr": "len(waiting(packers))"},
        },
        name="tasks.pack",
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return record

    # --8<-- [end:read]


def seize(app):
    app.add_resource("picker", current_cap=2, queue="priority", preempt=True)
    app.add_resource("bench", current_cap=1)
    app.add_service("picking", dist="constant", value=2)
    app.add_service("packing", dist="constant", value=3)
    app.add_arrival(
        "orders", dist="constant", value=4, spawn="pick", attributes={"rush": 0}
    )
    app.add_arrival("clearers", dist="constant", value=20, spawn="clear")

    # --8<-- [start:seize]
    @app.task(
        service_id="picking",
        # Asks for the picker now, with priority 1 and without taking the unit from
        # another order, and keeps it across the next task
        seize=Request(resource="picker", priority=1, preempt=False),
        next="pack",
    )
    def pick(task_id):
        return {"event_type": "order_picked"}

    # Gives the picker back when the packing ends
    @app.task(service_id="packing", resource_id="bench", release="picker")
    def pack(task_id):
        return {"event_type": "order_packed"}

    # Frees the picker from every rush order that still holds it
    @app.task(release=Release(resource="picker", task="pick", where="attr.rush"))
    def clear(task_id):
        return {"event_type": "picker_cleared"}

    # --8<-- [end:seize]


def belt(app):
    app.add_service("sealing", dist="constant", value=2)
    app.add_service("labelling", dist="constant", value=3)
    app.add_arrival("parcels", dist="constant", value=2, spawn="seal_parcel")

    # --8<-- [start:belt]
    app.add_resource("sealer", current_cap=1)
    app.add_resource("place", current_cap=3, max_cap=10)  # the room on the belt
    app.add_resource("labeller", current_cap=1)

    # The parcel stays in the sealer
    @app.task(
        service_id="sealing", resource_id="sealer", keep=["sealer"], next="move_to_belt"
    )
    def seal_parcel(task_id):
        return {"event_type": "sealed"}

    # Starts as soon as a place is free, and gives the sealer back then
    @app.task(resource_id="place", service_time=0, keep=["place"], next="label_parcel")
    def move_to_belt(task_id):
        return None

    # Gives the place back when the labeller takes the parcel
    @app.task(service_id="labelling", resource_id="labeller")
    def label_parcel(task_id):
        return {"event_type": "labelled"}

    # --8<-- [end:belt]


def fixed(app):
    # --8<-- [start:fixed]
    # Every order takes exactly 3 seconds
    app.add_service("packing", dist="constant", value=3)
    # --8<-- [end:fixed]
    # --8<-- [start:durations]
    # A text with a unit, or a number of seconds
    app.add_service("gift_wrapping", dist="lognormal", mean="5 min", std="3 min")
    # --8<-- [end:durations]
    # --8<-- [start:refused]
    try:
        app.add_service("checking", dist="normal", mean=3.0, std=-1.0)
    except ValueError as error:
        print(error)
    # --8<-- [end:refused]


def own_stream(app):
    # --8<-- [start:stream]
    def visitors(context):
        """Draws from a random stream of its own, named visitors."""
        stream = context.sampler.generator("visitors")
        while True:
            yield context.env.timeout(stream.exponential(10))

    app.add_process(visitors)
    # --8<-- [end:stream]


def labels(app):
    app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")

    @app.task(service_time=1)
    def pack(task_id):
        return {"event_type": "packed"}

    # --8<-- [start:record]
    # Changes the rate and publishes a ground-truth record of the change
    app.add_step(
        30,
        path="Shop.arrival.orders.rate",
        value=1.5,
        record={"fault": "order_surge", "cause": "flash sale"},
    )
    # A record with no change, such as a fault planted outside the model
    app.add_step(45, record={"fault": "label_printer_offline"})
    # --8<-- [end:record]


def fail(app):
    app.add_resource("packers", current_cap=1)
    app.add_service("packing", dist="constant", value=2)
    app.add_arrival("orders", dist="constant", value=3, spawn="pack")

    # --8<-- [start:fail]
    @app.task(
        service_id="packing",
        resource_id="packers",
        # The task fails when this holds after its service. A function of the task id and
        # the payload works too
        fail="t > 12",
        # The reason is text, a number or a generator
        fail_reason="after the cut-off",
        # Where the order goes after a failure
        on_fail="refund",
    )
    def pack(task_id):
        return {"event_type": "packed"}

    @app.task()
    def refund(task_id, upstream):
        return {"event_type": "refunded", "why": upstream.payload["reason"]}

    # --8<-- [end:fail]


def policy(app):
    from desflow import PythonDecisions

    def review(request):
        by_rule = request["send"]["policy"] == "rule"
        return "accept" if by_rule else "reject"

    app.add_arrival(
        "orders",
        dist="constant",
        value=9,
        spawn="review_order",
        attributes={"amount": 5},
    )
    # --8<-- [start:policy]
    app.add_variable("policy", "rule")  # or model
    app.add_decision("reviewer", PythonDecisions(review))

    @app.task(
        service_time=5,
        decide=Decide(
            from_="reviewer",
            send={
                "amount": generator({"gen": "attr", "name": "amount"}),
                "policy": generator({"gen": "param", "path": "Shop.variables.policy"}),
            },
            into="verdict",
            default="accept",
        ),
    )
    def review_order(task_id, entity):
        return {"verdict": entity.attributes["verdict"]}

    # --8<-- [end:policy]


def opening_hours(app):
    app.add_resource("packers", current_cap=0, max_cap=2)
    app.add_resource("printer", current_cap=1)
    app.add_service("packing", dist="exponential", mean="6 min")
    app.add_service("invoicing", dist="exponential", mean="3 min")
    # --8<-- [start:opening-hours]
    # Closed until the scenario opens it
    app.add_arrival(
        "orders",
        dist="exponential",
        mean="5 min",
        spawn="order",
        active=False,
        off_mode="restart",
    )

    # Goes on when the two child flows have both ended
    @app.task(
        wait=Wait(all={"goods": Wait(task="pack"), "invoice": Wait(task="invoice")})
    )
    def order(task_id):
        return {"event_type": "order_left"}

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "packed"}

    @app.task(service_id="invoicing", resource_id="printer")
    def invoice(task_id):
        return {"event_type": "invoiced"}

    packers = "Shop.resources.packers.current_cap"
    app.add_step("9 h", activate="orders")
    app.add_step("9 h", path=packers, value=1)
    app.add_step("12 h", path=packers, value=2)
    app.add_step("14 h", path=packers, value=1)
    app.add_step("17 h", deactivate="orders")
    app.add_step("17 h", path=packers, value=0)
    # --8<-- [end:opening-hours]


def items(app):
    # --8<-- [start:items]
    app.add_arrival(
        "orders",
        dist="exponential",
        rate=1,
        max_events=100,
        spawn="order",
        # How many items this order has
        attributes={"lines": generator({"gen": "integer", "bounds": [1, 5]})},
    )
    item = Template(
        {
            "order_id": {"gen": "expr", "expr": "arg.order_id"},
            "line": {"gen": "expr", "expr": "arg.line"},
            "amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
        },
        name="tasks.order_item",
    )
    whole = Template(
        {
            "order_id": {"gen": "var", "name": "order_id"},
            "total": {
                "gen": "expr",
                "expr": "sum([i.amount for i in wait.items.values])",
                "decimals": 2,
            },
        },
        name="tasks.order",
    )

    @app.task(
        vars_once={"order_id": {"gen": "sequence", "start": 1}},
        # Starts order_item once for each item, and goes on when all are written
        wait=Wait(
            all={
                "items": Wait(
                    each="attr.lines",
                    branch=Wait(
                        task="order_item",
                        args={
                            "order_id": {"gen": "var", "name": "order_id"},
                            "line": {"gen": "expr", "expr": "each.index + 1"},
                        },
                    ),
                )
            }
        ),
    )
    def order(task_id):
        return whole

    @app.task()
    def order_item(task_id):
        return item

    # --8<-- [end:items]


PARTS = (
    queue_order, limits, capacity, no_preempt, rank, seize, belt, fixed, own_stream,
    labels, fail, policy, opening_hours, items,
)  # fmt: skip


if __name__ == "__main__":
    for part in PARTS:
        app = shop()
        part(app)
        app.run(until="1 day" if part is opening_hours else 60)

    # --8<-- [start:factor]
    live = SimulationContext(
        sim_id="Shop", factor=1.0
    )  # 1 simulated second = 1 real second
    twice_as_fast = SimulationContext(sim_id="Shop", factor=0.5)
    unpaced = SimulationContext(sim_id="Shop", factor=0.0)  # takes no real time at all
    # --8<-- [end:factor]

    # --8<-- [start:go-live]
    go_live_at = datetime.now(timezone.utc)
    app = SimulationContext(
        sim_id="Shop",
        factor=0.0,  # until go_live_at
        logical_start_time=go_live_at - timedelta(days=7),
        go_live_at=go_live_at,  # from here, 1 simulated second per real second
    )
    # --8<-- [end:go-live]

    app = shop()
    app.add_resource("packers", current_cap=2).with_stats("typical")
    # --8<-- [start:resume]
    app.start(until=60)
    app.advance(30)
    # ... a pause, such as a stop in a debugger: the wall clock is now ahead of the run
    app.env.resume_pacing()  # from here, factor real seconds per simulation second
    app.advance(60)
    # --8<-- [end:resume]
    # --8<-- [start:readings]
    # Every statistic, by its name, during or after the run
    readings = app.env.stats.readings()
    print(readings["Shop.stats.resources.packers.utilization_avg"])
    # --8<-- [end:readings]
    app.close()

    app = shop()
    app.add_service("packing", dist="constant", value=1)
    # --8<-- [start:teardown]
    app.run(until="1 h")  # stops at 1 hour, and returns once the sinks have finished
    # --8<-- [end:teardown]
    assert issubclass(TaskFailed, Exception)
