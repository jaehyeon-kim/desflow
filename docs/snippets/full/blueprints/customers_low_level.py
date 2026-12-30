"""Five customers sign up, one a minute, with made-up names, phones and emails, low-level API.

Needs the fake extra. Run it with: python customers_low_level.py
"""

from faker import Faker

from desflow import ConsoleEgress, SimParameter, SimulationContext


def seeded_faker(sampler, field, locale="en_US"):
    """A Faker for one field, which gives the same values on every run."""
    faker = Faker(locale)
    seeds = sampler.generator(f"tasks.sign_up.payload.{field}#fake")
    faker.seed_instance(int(seeds.integers(2**32)))
    return faker


def customers(env, sampler):
    names = seeded_faker(sampler, "customer", "en_AU")
    phones = seeded_faker(sampler, "phone")
    emails = seeded_faker(sampler, "email")
    for task_id in range(5):
        yield env.timeout(60)
        value = {
            "customer": names.name(),
            "phone": phones.numerify("04## ### ###"),
            "email": emails.email(domain="example.com"),
        }
        key = f"customers-{task_id + 1}"
        env.publish_event(key, value, task="sign_up", instance=task_id)
        env.stats.task_finished("sign_up", task_id)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
    return [env.process(customers(env, sampler))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
