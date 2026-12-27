"""What the courier charges for a parcel, with one short line for each step, low-level API.

A large, light parcel takes much room in the van, so the courier charges for its size.
Run it with: python readable_formulas_low_level.py
"""

from desflow import ConsoleEgress, SimParameter, SimulationContext


# --8<-- [start:formulas]
def courier_fee(length, width, height, weight):
    """The weight charged and the fee, for sizes in cm and a weight in kg."""
    # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
    size_weight = length * width * height / 5000
    # The courier charges for the larger of the two weights
    charged = max(weight, size_weight)
    # 1.20 for each kg, but at least 4 and at most 15
    return charged, min(max(1.2 * charged, 4), 15)


# --8<-- [end:formulas]


def priced(sampler):
    """One parcel, measured at the packing bench, and what the courier charges."""

    def measure(name, low, high, decimals=None):
        # Each measure has a random sequence of its own
        draws = sampler.generator(f"tasks.price_parcel.vars.{name}")
        return round(draws.uniform(low, high), decimals)

    length = measure("length", 20, 60)
    width = measure("width", 15, 40)
    height = measure("height", 5, 30)
    weight = measure("weight", 0.5, 6, decimals=1)
    charged, fee = courier_fee(length, width, height, weight)
    return {
        "size_cm": [length, width, height],
        "weight_kg": weight,
        "charged_kg": round(charged, 2),
        "fee": round(fee, 2),
    }


def parcels(env, sampler):
    """Three parcels, 90 seconds apart, each priced when it comes."""
    for task_id in range(3):
        yield env.timeout(90)
        key = f"parcels-{task_id + 1}"
        env.publish_event(key, priced(sampler), task="price_parcel", instance=task_id)
        env.stats.task_finished("price_parcel", task_id)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
    return [env.process(parcels(env, sampler))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
