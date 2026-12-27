"""A line ranked by an expression, a rule that decides who may take the packer away, and a
record that says how many orders are served and how many wait.

Run it with: python ranked_line.py
"""

from desflow import ConsoleEgress, PreemptRule, QueueOrder, SimulationContext
from desflow.values import Template

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# --8<-- [start:rank]
app.add_resource(
    "packers",
    current_cap=1,
    max_cap=3,
    # The line is ranked by an expression read as each request joins; the lowest
    # rank is served first, and equal ranks are served the latest first
    queue=QueueOrder(rank="attr.tier", ties="lifo"),
    # A request takes a unit only from a holder whose rank is 2 or more above its own
    preempt=PreemptRule(when="holder.rank - request.rank >= 2", victim="holder.rank"),
)
# --8<-- [end:rank]
app.add_service("packing", dist="constant", value=4)
# Regular orders of tier 3, and a rush order of tier 1 every 15 s
app.add_arrival(
    "orders", dist="constant", value=3, spawn="pack", attributes={"tier": 3}
)
app.add_arrival("rush", dist="constant", value=15, spawn="pack", attributes={"tier": 1})

# --8<-- [start:read]
# held(r) lists the units in use and waiting(r) the requests in line, each with its
# entity, rank and time
record = Template(
    {
        "event_type": "packed",
        "in_use": {"gen": "expr", "expr": "len(held(packers))"},
        "waiting": {"gen": "expr", "expr": "len(waiting(packers))"},
    },
    name="tasks.pack",
)


@app.task(
    service_id="packing",
    resource_id="packers",
    # An order that loses its packer goes to this task
    on_interrupt="abandon",
    on_interrupt_next="apologise",
)
def pack(task_id):
    return record


# --8<-- [end:read]


@app.task()
def apologise(task_id):
    return {"event_type": "apologised"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
