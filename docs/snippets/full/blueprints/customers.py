"""Five customers sign up, one a minute, with made-up names, phones and emails, builder API.

Needs the fake extra. Run it with: python customers.py
"""

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("customers", gap="1 min", max_events=5, spawn="sign_up")

customer = Template(
    {
        "customer": {"gen": "fake", "method": "name", "locale": "en_AU"},
        "phone": {"gen": "fake", "method": "numerify", "args": ["04## ### ###"]},
        "email": {
            "gen": "fake",
            "method": "email",
            "kwargs": {"domain": "example.com"},
        },
    },
    name="tasks.sign_up",
)


@app.task()
def sign_up(task_id):
    return customer


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
