"""The questions that the Learn pages ask with a command, asked in Python of the
low-level shops of those pages. tests/docs/test_docs_learn_commands.py runs each
function."""


def ten_runs():
    # --8<-- [start:ten-runs]
    from trusting_results_low_level import WARMUP, model

    from desflow import LowLevelModel, replicate

    shop = LowLevelModel(model, sim_id="Shop")
    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 10, seed=42, until=3600, warmup=WARMUP, measures=WAIT)
    print(result.summary_text())
    # --8<-- [end:ten-runs]


def precision():
    # --8<-- [start:precision]
    from trusting_results_low_level import WARMUP, model

    from desflow import LowLevelModel, replicate

    shop = LowLevelModel(model, sim_id="Shop")
    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(
        shop, 10, seed=42, until=3600, warmup=WARMUP, measures=WAIT, precision=0.1
    )
    print(result.summary_text())
    # --8<-- [end:precision]


def warmup():
    # --8<-- [start:warmup]
    from trusting_results_low_level import model

    from desflow import LowLevelModel
    from desflow.analysis import find_warmup

    shop = LowLevelModel(model, sim_id="Shop")
    MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
    found = find_warmup(shop, MEASURES, seed=42, until=3600)
    print(found.text())
    # --8<-- [end:warmup]


def complete_warmup():
    # --8<-- [start:complete-warmup]
    from complete_model_low_level import SHOP

    from desflow.analysis import find_warmup

    MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
    found = find_warmup(SHOP, MEASURES, seed=42, until=3600)
    print(found.text())
    # --8<-- [end:complete-warmup]


def forty_hours():
    # --8<-- [start:forty-hours]
    from choosing_inputs_low_level import order_generator, params

    from desflow import DynamicResource, LowLevelModel, replicate

    def model(env, sampler):
        env.registry.register_sim_parameter(params())
        packers = DynamicResource(env, "Shop", "packers")
        env.process(order_generator(env, sampler, packers, "constant"))

    shop = LowLevelModel(model, sim_id="Shop")
    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 40, seed=42, until=3600, measures=WAIT)
    print(result.summary_text())
    # --8<-- [end:forty-hours]


def test_seven_orders():
    # --8<-- [start:test]
    from first_shop_low_level import SINKS, run

    from desflow import InMemoryEgress

    def test_seven_orders_in_20_seconds():
        memory = InMemoryEgress()
        SINKS[:] = [memory]
        run(factor=0)
        types = [row["event_type"] for row in memory.table("events").to_pylist()]
        assert types.count("order_packed") == 7

    # --8<-- [end:test]
    test_seven_orders_in_20_seconds()
