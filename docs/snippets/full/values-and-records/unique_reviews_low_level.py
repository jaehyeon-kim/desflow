"""A unique value built from others, low-level API: each review text is new, and when a
text repeats, its opener and product are drawn again.

Run it with: python unique_reviews_low_level.py
"""

from desflow import ConsoleEgress, SimulationContext


# --8<-- [start:review]
def review(env, sampler, number, seen):
    """Writes one review with a text that no review before it has."""
    openers = sampler.generator("tasks.review.vars.opener")
    products = sampler.generator("tasks.review.vars.product")
    for _ in range(1000):
        opener = ["The", "My"][openers.integers(2)]
        product = ["kettle", "lamp", "radio"][products.integers(3)]
        text = f"{opener} {product} works."
        if text not in seen:
            break
    else:
        raise ValueError(f"no new text after {len(seen)} reviews")
    seen.add(text)
    key, task_id = f"reviews-{number}", number - 1
    env.publish_event(key, {"status": "started"}, task="review", instance=task_id)
    env.stats.task_started("review", task_id)
    yield env.timeout(0)
    value = {"number": number, "product": product, "text": text}
    env.publish_event(key, value, task="review", instance=task_id)
    env.stats.task_finished("review", task_id)


# --8<-- [end:review]
def model(env, sampler):
    """Starts six reviews, and returns their processes."""
    seen = set()
    return [env.process(review(env, sampler, n, seen)) for n in range(1, 7)]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run()
