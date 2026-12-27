"""What replaces the study options of the desflow commands, low-level API."""


def replications():
    # --8<-- [start:replications]
    from shop_low_level import shop

    from desflow import replicate

    MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
    result = replicate(shop, 10, seed=42, until=3600, measures=MEASURES)
    print(result.summary_text())
    # --8<-- [end:replications]
    return result


def measures():
    # --8<-- [start:measures]
    from shop_low_level import shop

    from desflow import replicate

    MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
    # Two statistics at a 99% level
    result = replicate(shop, 10, seed=42, until=3600, measures=MEASURES, level=0.99)
    print(result.summary_text())
    # --8<-- [end:measures]
    return result


def precision():
    # --8<-- [start:precision]
    from shop_low_level import shop

    from desflow import replicate

    WAIT = ["tasks.pack.wait_mean"]
    # As many replications as a half-width within 10% needs, 200 at most
    result = replicate(
        shop, 10, seed=42, until=3600, measures=WAIT, precision=0.1, max_n=200
    )
    print(result.summary_text())
    # --8<-- [end:precision]
    return result


def summary(result):
    # --8<-- [start:summary]
    import json
    from pathlib import Path

    # result is what replicate returned; summary has a row for each measure
    Path("summary.json").write_text(json.dumps(result.summary, indent=2))
    # --8<-- [end:summary]


def records():
    # --8<-- [start:records]
    from shop_low_level import model

    from desflow import ConsoleEgress, DynamicRealtimeEnvironment, Sampler

    # Every record of a 20-second run, printed as JSON lines
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([ConsoleEgress(format="json")])
    model(env, Sampler(seed=42))
    env.run(until=20)
    env.teardown()
    # --8<-- [end:records]


def warmup():
    # --8<-- [start:warmup]
    from shop_low_level import shop

    from desflow.analysis import find_warmup

    found = find_warmup(shop, ["tasks.pack.wait_mean"], seed=42, until=28800)
    print(found.text())
    # --8<-- [end:warmup]
    return found


def test_two_packers():
    # --8<-- [start:test]
    from shop_low_level import shop

    from desflow import replicate

    result = replicate(shop, 2, seed=42, until=600, measures=["tasks.pack.finished"])
    assert result.values["tasks.pack.finished"] == [223, 225]
    # --8<-- [end:test]
