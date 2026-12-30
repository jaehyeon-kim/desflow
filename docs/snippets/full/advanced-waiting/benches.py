"""Pick a Member of a Family: an order goes to the bench with the shortest line, and each
order has a reply signal of its own.

Run it with: python benches.py
"""

from desflow import ConsoleEgress, Fire, Member, On, SimulationContext, Wait
from desflow.values import generator

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_egress(ConsoleEgress(format="json"))

# --8<-- [start:benches]
# Three benches, bench[0] to bench[2], each an ordinary resource of one unit
app.add_resource("bench", family=True, members=3, current_cap=1)
# --8<-- [end:benches]
# --8<-- [start:reply]
# One signal for each order, reply[1], reply[2], ...; the member is made at its first
# use
app.add_signal("reply", family=True, once=True)
# --8<-- [end:reply]

app.add_service("packing", "constant", value=4)
app.add_arrival(
    "orders",
    "constant",
    value=2,
    spawn="pack",
    attributes={"number": generator({"gen": "sequence", "start": 1})},
)
# The customer of each order waits for the reply
app.add_arrival(
    "customers",
    "constant",
    value=2,
    spawn="hear_reply",
    attributes={"number": generator({"gen": "sequence", "start": 1})},
)


# --8<-- [start:tasks]
@app.task(
    service_id="packing",
    # The member of the family with the fewest users and waiting requests
    resource_id=Member(of="bench", lowest="member.users + member.queue"),
    next="thank",
)
def pack(task_id):
    return {"event_type": "packed"}


@app.task(
    # Fires this order's own signal, and no other order's
    on=[On(fire=Fire(signal=Member(of="reply", key="attr.number"), value="thanks"))]
)
def thank(task_id):
    return {"event_type": "thanked"}


# --8<-- [end:tasks]


@app.task(wait=Wait(signal=Member(of="reply", key="attr.number")))
def hear_reply(task_id):
    return {"event_type": "reply_heard"}


if __name__ == "__main__":
    app.run(until="30 s")
