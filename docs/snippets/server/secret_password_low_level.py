"""A low-level shop that writes to a PostgreSQL whose password is a secret of the server."""

import os

from desflow import PostgresEgress, SimulationContext


def take_orders(env):
    number = 0
    while True:
        yield env.timeout(2)
        number += 1
        env.publish_event(f"orders-{number}", {"status": "taken"})


def model(env, sampler):
    return [env.process(take_orders(env))]


app = SimulationContext(sim_id="Shop").add_low_level(model)
# --8<-- [start:egress]
app.add_egress(
    PostgresEgress(
        "postgresql://shop@db.example.com:5432/shop",
        password=os.environ["SHOP_DB_PASSWORD"],
        table_name="orders",
    )
)
# --8<-- [end:egress]
