"""Small parts of a shop in the low-level API, which several pages show.

Each function builds one shop, runs it and checks what it did.
"""

import inspect
from collections import deque
from datetime import datetime, timezone

import simpy
from simpy.resources.resource import Preempted

from desflow import (
    CapacityConfig,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Entity,
    InMemoryEgress,
    Sampler,
    SimParameter,
    Step,
    TaskFailed,
    read_trace,
    run_scenario,
)


def open_shop(**parameters):
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(SimParameter(sim_id="Shop", **parameters))
    records = InMemoryEgress()
    env.setup_egress([records])
    return env, records


def rows(env, records):
    env.teardown()
    return records.table().to_pylist()


ONE = CapacityConfig(current_cap=1, max_cap=1)


def priority():
    env, records = open_shop(resources={"packers": ONE})
    packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

    # --8<-- [start:priority]
    def pack_order(env, entity):
        # The order's own number when it joins the queue; without one it is 0
        with packers.request(priority=entity.attributes["tier"]) as request:
            yield request
            yield env.timeout(1.5)
        env.publish_event(entity.key, {"event_type": "order_packed"})

    # --8<-- [end:priority]

    # --8<-- [start:no-preempt]
    def pack_gift(env, key):
        # Served before any regular order that waits, but waits for the packer to be free
        with packers.request(priority=0, preempt=False) as request:
            yield request
            yield env.timeout(2)
        env.publish_event(key, {"event_type": "gift_packed"})

    # --8<-- [end:no-preempt]

    for number, tier in enumerate((2, 2, 2), start=1):
        order = Entity(f"orders-{number}", "orders", {"tier": tier})
        env.process(pack_order(env, order))
    env.process(pack_gift(env, "gifts-1"))
    env.run(until=0.5)
    # --8<-- [start:read]
    # Who is served, since when, and how many wait
    for request in packers.users:
        print(request.priority, request.usage_since)
    print(len(packers.queue), "waiting")
    # --8<-- [end:read]
    env.run(until=20)
    keys = [row["key"] for row in rows(env, records)]
    assert keys == ["orders-1", "gifts-1", "orders-2", "orders-3"]


def limits():
    env, records = open_shop(resources={"packers": ONE})
    # --8<-- [start:limits]
    # At most 3 requests wait; a fourth is refused
    packers = DynamicResource(env, "Shop", "packers", queue_limit=3)
    # --8<-- [end:limits]
    assert packers.capacity == 1
    env.teardown()


def families():
    benches = {f"bench{number}": ONE for number in range(3)}
    env, records = open_shop(resources=benches)
    # --8<-- [start:family]
    # Three benches, each an ordinary resource of one unit with its own line
    benches = {n: DynamicResource(env, "Shop", f"bench{n}") for n in range(3)}
    replies = {}  # one event for each order, made at its first use

    def pack(env, number):
        # The bench with the fewest users and waiting requests
        bench = min(benches.values(), key=lambda one: one.in_use + len(one.queue))
        with bench.request() as request:
            yield request
            yield env.timeout(4)
        replies.setdefault(number, env.event()).succeed()

    def customer(env, number):
        yield replies.setdefault(number, env.event())
        env.publish_event(f"orders-{number}", {"event_type": "thanked"})

    # --8<-- [end:family]
    for number in range(1, 5):
        env.process(pack(env, number))
        env.process(customer(env, number))
    env.run(until=20)
    assert [row["sim_ts"] for row in rows(env, records)] == [4, 4, 4, 8]


def seize():
    env, records = open_shop(resources={"picker": ONE, "bench": ONE})
    picker = DynamicResource(env, "Shop", "picker")
    bench = DynamicResource(env, "Shop", "bench")

    # --8<-- [start:seize]
    def order(env, key):
        held = picker.request()  # asks for the picker, and keeps it across both steps
        yield held
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "order_picked"})
        with bench.request() as request:
            yield request
            yield env.timeout(3)
        env.publish_event(key, {"event_type": "order_packed"})
        picker.release(held)  # gives the picker back when the packing ends

    # --8<-- [end:seize]
    env.process(order(env, "orders-1"))
    env.process(order(env, "orders-2"))
    env.run(until=20)
    assert [row["sim_ts"] for row in rows(env, records)] == [2, 5, 7, 10]


def belt():
    three = CapacityConfig(current_cap=3, max_cap=10)
    env, records = open_shop(resources={"sealer": ONE, "place": three, "labeller": ONE})
    sealer = DynamicResource(env, "Shop", "sealer")
    place = DynamicResource(env, "Shop", "place")
    labeller = DynamicResource(env, "Shop", "labeller")

    # --8<-- [start:belt]
    def parcel(env, key):
        sealing = sealer.request()
        yield sealing
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "sealed"})
        # The parcel stays in the sealer until a place on the belt is free
        waiting = place.request()
        yield waiting
        sealer.release(sealing)
        with labeller.request() as labelling:
            yield labelling
            place.release(waiting)  # the labeller has taken the parcel
            yield env.timeout(3)
        env.publish_event(key, {"event_type": "labelled"})

    # --8<-- [end:belt]
    for number in range(1, 9):
        env.process(parcel(env, f"parcels-{number}"))
    env.run(until=60)
    done = [
        row["sim_ts"] for row in rows(env, records) if row["event_type"] == "labelled"
    ]
    assert done == [5, 8, 11, 14, 17, 20, 23, 26]


def times():
    # --8<-- [start:families]
    # A hard minimum, a time to failure, a histogram of data, and weighted values
    labelling = DistributionConfig(dist="truncated_normal", mean=1.0, std=1.0, low=0.2)
    station_failure = DistributionConfig(dist="weibull", shape=1.5, scale=600)
    measured_packing = DistributionConfig(
        dist="empirical", edges=[1, 2, 3, 4], counts=[5, 3, 2]
    )
    scanning = DistributionConfig(dist="empirical", values=[0.5, 2], weights=[4, 1])
    # --8<-- [end:families]
    # --8<-- [start:weighted-gap]
    # A gap of 1 s three times in four, and 5 s otherwise
    batches = DistributionConfig(dist="empirical", values=[1, 5], weights=[3, 1])
    # --8<-- [end:weighted-gap]
    # --8<-- [start:durations]
    # Seconds only: 5 minutes, and 3 minutes
    gift_wrapping = DistributionConfig(dist="lognormal", mean=300, std=180)
    # --8<-- [end:durations]
    sampler = Sampler(seed=42)
    all_of_them = (labelling, station_failure, measured_packing, scanning, batches)
    for config in (*all_of_them, gift_wrapping):
        assert sampler.sample(config) > 0


def entities():
    env, records = open_shop()

    # --8<-- [start:attributes]
    def check_order(env, order):
        yield env.timeout(1)
        order.attributes["backordered"] = 1  # changed when the task finishes
        env.publish_event(order.key, {"event_type": "checked", **order.attributes})

    # Each order starts with these attributes
    env.process(check_order(env, Entity("orders-1", "orders", {"gift": 0})))
    env.process(check_order(env, Entity("gifts-1", "gifts", {"gift": 1})))
    # --8<-- [end:attributes]

    # --8<-- [start:keys]
    def returns(env, sampler, gap):
        number = 0
        while True:
            yield env.timeout(sampler.sample(gap))
            number += 1
            # ret-00001, ret-00002 instead of returns-1
            env.process(check_order(env, Entity(f"ret-{number:05d}", "returns")))

    # --8<-- [end:keys]
    gap = DistributionConfig(dist="exponential", mean=20)
    env.process(returns(env, Sampler(seed=42), gap))

    # --8<-- [start:key]
    def sign_up(env, number):
        customer_id = f"c-{number}"
        yield env.timeout(1)
        # The record carries the customer id as its key
        env.publish_event(customer_id, {"customer_id": customer_id}, task="sign_up")

    # --8<-- [end:key]
    env.process(sign_up(env, 1))

    # --8<-- [start:warehouses]
    COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
    WAREHOUSES = {"north": {"city": "Newcastle"}, "south": {"staff": 2}}

    def report_parcels(env, warehouse):
        for _ in range(2):
            yield env.timeout(3600)
            env.publish_event(warehouse.key, dict(warehouse.attributes))

    for name, own in WAREHOUSES.items():
        env.process(report_parcels(env, Entity(name, "warehouses", {**COMMON, **own})))
    # --8<-- [end:warehouses]
    env.run(until=2 * 3600 + 1)
    keys = {row["key"] for row in rows(env, records)}
    assert {"orders-1", "gifts-1", "ret-00001", "c-1", "north", "south"} <= keys


def earlier_values():
    env, records = open_shop()
    sampler = Sampler(seed=42)

    # --8<-- [start:earlier]
    customers = ["c-1", "c-2"]  # each sign-up adds one
    totals = deque(maxlen=10)  # the last ten
    running = 0.0

    def place_order(env, key, stream):
        nonlocal running
        yield env.timeout(1)
        total = round(stream.uniform(5, 200), 2)
        totals.append(total)
        running += total
        customer_id = customers[stream.integers(len(customers))]
        value = {"customer_id": customer_id, "total": total, "running_total": running}
        env.publish_event(key, value, task="place_order")

    # --8<-- [end:earlier]

    # --8<-- [start:carry]
    is_open = {"night": False}  # the arrivals look here before they start an order

    def close_shop(env):
        yield env.timeout(10)
        env.publish_event("shop", {"event_type": "shop_closed"}, task="close_shop")
        is_open["night"] = True
        yield env.process(day_report(env, closed_at=env.now))

    def day_report(env, closed_at):
        yield env.timeout(0)
        value = {"closed_at": closed_at, "mean_total": sum(totals) / len(totals)}
        env.publish_event("shop", value, task="day_report")

    # --8<-- [end:carry]
    for number in range(1, 6):
        env.process(
            place_order(env, f"orders-{number}", sampler.generator("tasks.place_order"))
        )
    env.process(close_shop(env))
    env.run(until=20)
    report = rows(env, records)[-1]
    assert report["closed_at"] == 10 and is_open["night"]
    assert abs(report["mean_total"] - sum(totals) / 5) < 1e-9


def items():
    env, records = open_shop()

    # --8<-- [start:items]
    def order(env, order_id, stream):
        total = 0.0
        # One to five items; each is a record of its own
        for line in range(1, stream.integers(1, 5, endpoint=True) + 1):
            amount = round(stream.uniform(5, 200), 2)
            total += amount
            item = {"order_id": order_id, "line": line, "amount": amount}
            env.publish_event(f"orders-{order_id}", item, task="order_item")
        whole = {"order_id": order_id, "total": round(total, 2)}
        env.publish_event(f"orders-{order_id}", whole, task="order")
        yield env.timeout(0)

    # --8<-- [end:items]
    env.process(order(env, 1, Sampler(seed=42).generator("orders")))
    env.run(until=1)
    *lines, whole = rows(env, records)
    assert lines and whole["total"] == round(sum(one["amount"] for one in lines), 2)


def reorder():
    stock = ContainerConfig(current_cap=200, max_cap=200, level=60)
    env, records = open_shop(containers={"boxes": stock})
    boxes = DynamicContainer(env, "Shop", "boxes")

    # --8<-- [start:reorder]
    def pack_orders(env):
        while True:
            yield env.timeout(300)
            yield boxes.get(1)
            env.publish_event("shop", {"event_type": "order_packed"})

    def watch_stock(env):
        while True:
            if boxes.level > 20:
                yield env.timeout(60)  # looks again in a minute
                continue
            env.publish_event("shop", {"event_type": "boxes_ordered"})
            yield env.timeout(5 * 3600)
            yield boxes.put(80)
            env.publish_event("shop", {"event_type": "boxes_delivered"})

    # --8<-- [end:reorder]
    env.process(pack_orders(env))
    env.process(watch_stock(env))
    env.run(until=24 * 3600)
    seen = [row["event_type"] for row in rows(env, records)]
    assert "boxes_ordered" in seen and "boxes_delivered" in seen


def readings():
    env, records = open_shop(
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
        resources={"packers": ONE},
    )
    packers = DynamicResource(env, "Shop", "packers")

    # --8<-- [start:readings]
    def packers_report(env):
        """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
        while True:
            waiting = len(packers.queue) / max(packers.capacity, 1)
            env.publish_telemetry("Shop.waiting_per_packer", waiting)
            rate = env.registry.get("Shop.arrival.orders.rate").value
            env.publish_telemetry("Shop.arrival_rate", rate)
            yield env.timeout(30)

    env.process(packers_report(env))
    # --8<-- [end:readings]

    # --8<-- [start:record]
    STEPS = [
        # Changes the rate and publishes a ground-truth record of the change
        Step(
            at=30,
            path="Shop.arrival.orders.rate",
            value=1.5,
            record={"fault": "order_surge", "cause": "flash sale"},
        ),
        # A record with no change, such as a fault planted outside the model
        Step(at=45, record={"fault": "label_printer_offline"}),
    ]
    env.process(run_scenario(env, STEPS, until=60))
    # --8<-- [end:record]
    env.run(until=61)
    env.teardown()
    assert env.registry.get("Shop.arrival.orders.rate").value == 1.5


def failures():
    env, records = open_shop()

    # --8<-- [start:fail]
    def pack(env):
        yield env.timeout(5)
        if env.now > 12:
            raise TaskFailed("pack", "after the cut-off")
        env.publish_event("orders", {"event_type": "packed"})

    def order(env):
        try:
            yield env.process(pack(env))
        except TaskFailed as failure:
            # What on_fail would start
            why = {"event_type": "refunded", "why": failure.reason}
            env.publish_event("orders", why)

    # --8<-- [end:fail]

    def orders(env):
        while True:
            env.process(order(env))
            yield env.timeout(10)

    env.process(orders(env))
    env.run(until=20)
    seen = [row["event_type"] for row in rows(env, records)]
    assert seen == ["packed", "refunded"]

    # --8<-- [start:continue]
    # stop is the default; continue logs a failure nobody handles, and the run goes on
    env = DynamicRealtimeEnvironment(factor=0, on_unhandled_failure="continue")
    # --8<-- [end:continue]
    env.process(pack(env))
    env.run(until=60)
    env.teardown()

    env = DynamicRealtimeEnvironment(factor=0)

    # --8<-- [start:stop-event]
    closing = env.event()

    def close(env):
        yield env.timeout(9)
        closing.fail(RuntimeError("5 boxes are missing"))

    env.process(close(env))
    try:
        env.run(until=closing)  # raises the exception the event failed with
    except RuntimeError as failure:
        print(f"closing failed: {failure}")
    # --8<-- [end:stop-event]
    env.teardown()


def interrupts():
    env, records = open_shop(resources={"packers": ONE})
    packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

    # --8<-- [start:abandon]
    def pack_gift(env, key):
        try:
            with packers.request(priority=1) as request:
                yield request
                yield env.timeout(6)
            env.publish_event(key, {"event_type": "gift_packed"})
        except simpy.Interrupt as interrupt:
            # Another order took the packer, so the gift is packed by hand instead
            assert isinstance(interrupt.cause, Preempted)
            yield env.timeout(6)
            env.publish_event(key, {"event_type": "packed_by_hand"})

    # --8<-- [end:abandon]

    # --8<-- [start:resume]
    def print_label(env, key):
        left = 5.0
        while left > 0:
            start = env.now
            try:
                yield env.timeout(left)
                left = 0
            except simpy.Interrupt:
                left -= env.now - start
                yield env.process(retool(env, key))  # then the time it had left
        env.publish_event(key, {"event_type": "label_printed"})

    def retool(env, key):
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "retooled"})

    # --8<-- [end:resume]

    def rush(env, printing):
        yield env.timeout(3)
        with packers.request(priority=0) as request:
            yield request
            printing.interrupt("jam")
            yield env.timeout(1)

    env.process(pack_gift(env, "gifts-1"))
    printing = env.process(print_label(env, "labels-1"))
    env.process(rush(env, printing))
    env.run(until=20)
    seen = [(row["sim_ts"], row["event_type"]) for row in rows(env, records)]
    assert seen == [(5, "retooled"), (7, "label_printed"), (9, "packed_by_hand")]


def open_work():
    units = CapacityConfig(current_cap=2, max_cap=2)
    env, records = open_shop(resources={"packers": units})
    packers = DynamicResource(env, "Shop", "packers")

    # --8<-- [start:open-work]
    def pack_order(env, key, left=300):
        with packers.request() as request:
            yield request
            yield env.timeout(left)
        env.publish_event(key, {"event_type": "order_packed"})

    # In service first, with the time each has left, because SimPy starts processes in
    # the order in which they are made; then the ones that wait, the longest wait first
    env.process(pack_order(env, "order-16", left=60))
    env.process(pack_order(env, "order-17", left=180))
    env.process(pack_order(env, "order-18"))
    env.run(until=1800)
    # --8<-- [end:open-work]
    seen = [(row["sim_ts"], row["key"]) for row in rows(env, records)]
    assert seen == [(60, "order-16"), (180, "order-17"), (360, "order-18")]


def replay_files():
    def pack(env, row):
        yield env.timeout(1)

    # --8<-- [start:cloud]
    def rows_of_file(path):
        """The rows of a Parquet file on S3-compatible storage, here SeaweedFS."""
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )
        return pq.read_table(path, filesystem=storage).to_pylist()

    # --8<-- [end:cloud]

    # --8<-- [start:query]
    async def rows_of_query():
        """The orders of one day, by the time they were placed."""
        import asyncpg

        database = await asyncpg.connect(
            "postgresql://user:password@127.0.0.1:5432/odctl"
        )
        try:
            found = await database.fetch(
                "SELECT placed_at, order_id, items FROM orders "
                "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
            )
        finally:
            await database.close()
        return [dict(row) for row in found]

    # --8<-- [end:query]

    # --8<-- [start:replay]
    def replay(env, rows):
        """Starts each order at its own time."""
        first = env.start_datetime
        for row in read_trace(rows, time="placed_at", unit="timestamp", start=first):
            yield env.timeout(row.time - env.now)
            env.process(pack(env, row))

    # --8<-- [end:replay]
    nine = datetime(2027, 1, 4, 9, tzinfo=timezone.utc)
    env = DynamicRealtimeEnvironment(factor=0, logical_start_time=nine)
    stamps = ("2027-01-04T09:00:00Z", "2027-01-04T09:00:05Z")
    env.process(replay(env, [{"placed_at": one} for one in stamps]))
    env.run()
    assert env.now == 6
    env.teardown()
    assert callable(rows_of_file) and inspect.iscoroutinefunction(rows_of_query)


PARTS = (
    priority, limits, families, seize, belt, times, entities, earlier_values, items,
    reorder, readings, failures, interrupts, open_work, replay_files,
)  # fmt: skip


if __name__ == "__main__":
    for part in PARTS:
        part()
