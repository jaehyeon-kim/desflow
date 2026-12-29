"""A unique value built from vars, builder API: each review text is new, and when a text
repeats, the task's vars are drawn again and the whole record is made again.

Run it with: python unique_reviews.py
"""

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template

app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
app.add_initial_arrival("reviews", 6, spawn="review")

# --8<-- [start:review]
written = Template(
    {
        "number": {"gen": "sequence", "start": 1},
        "product": {"gen": "var", "name": "product"},
        "text": {
            "gen": "format",
            "template": "{opener} {product} works.",
            "unique": True,
        },
    },
    name="tasks.review",
)


@app.task(
    vars={
        "opener": {"gen": "one_of", "choices": ["The", "My"]},
        "product": {"gen": "one_of", "choices": ["kettle", "lamp", "radio"]},
    }
)
def review(task_id):
    return written


# --8<-- [end:review]
if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run()
