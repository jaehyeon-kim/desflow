"""What does the model do to the packing queue, compared with the rule?

The Low-level form of review_policy.yaml and review_policy_experiment.yaml. Keep it
beside review_policy_logic.py. Times are in seconds. Run it with:
python review_policy_study_low_level.py
"""

from review_policy_logic import review

from desflow import (
    CapacityConfig,
    Compare,
    DistributionConfig,
    DynamicResource,
    ExperimentSpec,
    LowLevelModel,
    PythonDecisions,
    SimParameter,
    run_experiment,
)

PARAMS = SimParameter(
    sim_id="Shop",
    variables={"policy": "rule"},  # or model
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.05)},
    service={"pack": DistributionConfig(dist="lognormal", mean=40, std=10)},
    resources={
        "reviewers": CapacityConfig(current_cap=2, max_cap=5),
        "packers": CapacityConfig(current_cap=2, max_cap=5),
    },
)


def order(env, sampler, reviewers, packers, number, facts, bad):
    """One order: reviewed, and packed when it is accepted."""
    with reviewers.request() as request:
        yield request
        # --8<-- [start:policy]
        # Sends who answers, rule or model, with the question
        policy = env.registry.get("Shop.variables.policy").value
        verdict = yield env.decide(
            "reviewer",
            {**facts, "policy": policy},
            key=f"orders-{number + 1}",
            task="review_order",
            instance=number,
            default="accept",
        )
        # --8<-- [end:policy]
        yield env.timeout(5)
    if verdict != "accept":
        return
    env.stats.task_queued("pack_order", number)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack_order", number)
        yield env.timeout(sampler.sample(env.registry.get_config("Shop.service.pack")))
    env.stats.task_finished("pack_order", number)
    if bad:  # a bad order that was accepted
        env.stats.task_queued("chargeback", number)
        env.stats.task_started("chargeback", number)
        env.stats.task_finished("chargeback", number)


def orders(env, sampler, reviewers, packers):
    """Each order has an amount, a new or known customer, and may never be paid."""
    draw = "arrivals.orders.attributes"
    amounts = sampler.generator(f"{draw}.amount")
    new = sampler.generator(f"{draw}.new_customer")
    risky, normal = (sampler.generator(f"{draw}.bad.{x}") for x in ("then", "else"))
    gap = env.registry.get_config("Shop.arrival.orders")
    number = 0
    while True:
        yield env.timeout(sampler.sample(gap))
        facts = {
            "amount": round(float(amounts.uniform(5, 500)), 2),
            "new_customer": int(new.integers(0, 1, endpoint=True)),
        }
        # Large orders of new customers are often never paid. The reviewer cannot see it
        if facts["new_customer"] and facts["amount"] > 250:
            bad = risky.random() < 0.6
        else:
            bad = normal.random() < 0.03
        env.process(order(env, sampler, reviewers, packers, number, facts, bad))
        number += 1


def model(env, sampler):
    """The shop in a given environment: the experiment sets the statistics."""
    env.registry.register_sim_parameter(PARAMS)
    env.setup_decisions({"reviewer": PythonDecisions(review)})
    reviewers = DynamicResource(env, "Shop", "reviewers")
    packers = DynamicResource(env, "Shop", "packers")
    env.process(orders(env, sampler, reviewers, packers))


# --8<-- [start:study]
EXPERIMENT = ExperimentSpec(
    experiment="review-policy",
    question="What does the model do to the packing queue, compared with the rule?",
    model=LowLevelModel(model, sim_id="Shop"),
    until=4 * 3600,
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
