"""What does the model do to the packing queue, compared with the rule?

The Builder form of review_policy.yaml and review_policy_experiment.yaml. Keep it beside
review_policy_logic.py. Run it with: python review_policy_study.py
"""

from review_policy_logic import review

from desflow import (
    Compare,
    Decide,
    ExperimentSpec,
    Next,
    PythonDecisions,
    Rule,
    SimulationContext,
    run_experiment,
)
from desflow.values import generator


def shop() -> SimulationContext:
    """A new shop: the variable `policy` chooses who reviews an order."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("reviewers", current_cap=2, max_cap=5)
        .add_resource("packers", current_cap=2, max_cap=5)
        .add_service("pack", dist="lognormal", mean=40, std=10)
        .add_arrival(
            "orders",
            dist="exponential",
            rate=0.05,
            attributes={
                "amount": generator(
                    {"gen": "uniform", "low": 5, "high": 500, "decimals": 2}
                ),
                "new_customer": generator({"gen": "integer", "bounds": [0, 1]}),
                # Large orders of new customers are often never paid. The reviewer
                # cannot see it
                "bad": generator(
                    {
                        "gen": "when",
                        "condition": "attr.new_customer == 1 and attr.amount > 250",
                        "then": {"gen": "boolean", "p": 0.6},
                        "else": {"gen": "boolean", "p": 0.03},
                    }
                ),
            },
            spawn="review_order",
        )
    )

    # --8<-- [start:policy]
    app.add_variable("policy", "rule")  # or model
    app.add_decision("reviewer", PythonDecisions(review))

    @app.task(
        resource_id="reviewers",
        service_time=5,
        decide=Decide(
            from_="reviewer",
            send={
                "amount": generator({"gen": "attr", "name": "amount"}),
                "new_customer": generator({"gen": "attr", "name": "new_customer"}),
                "policy": generator({"gen": "param", "path": "Shop.variables.policy"}),
            },
            into="verdict",
            default="accept",
        ),
        next=Next(when=[Rule(condition="attr.verdict == 'accept'", task="pack_order")]),
    )
    def review_order(task_id, entity):
        return {"verdict": entity.attributes["verdict"]}

    # --8<-- [end:policy]

    @app.task(
        service_id="pack",
        resource_id="packers",
        next=Next(when=[Rule(condition="attr.bad", task="chargeback")]),
    )
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    # A bad order that was accepted
    @app.task()
    def chargeback(task_id):
        return {"event_type": "chargeback"}

    return app


# --8<-- [start:study]
EXPERIMENT = ExperimentSpec(
    experiment="review-policy",
    question="What does the model do to the packing queue, compared with the rule?",
    model=shop,
    until="4 h",
    replications=10,
    seed=42,
    measures=[
        "tasks.pack_order.wait_mean",
        "tasks.pack_order.finished",
        "tasks.chargeback.finished",
    ],
    variants={"rule": {}, "model": {"Shop.variables.policy": "model"}},
    compare=[Compare(baseline="rule", variant="model")],
    output="results/review-policy",
)
# --8<-- [end:study]

if __name__ == "__main__":
    for row in run_experiment(EXPERIMENT).comparisons:
        print(f"{row['measure']}: {row['difference']:.1f} ± {row['half_width']:.1f}")
