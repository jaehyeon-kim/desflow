"""What replaces the study options of the desflow commands, builder API."""


def replications():
    # --8<-- [start:replications]
    from shop import shop

    from desflow import replicate

    result = replicate(shop, 10, seed=42, until="1 h")
    print(result.summary_text())
    # --8<-- [end:replications]
    return result


def measures():
    # --8<-- [start:measures]
    from shop import shop

    from desflow import replicate

    MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
    # Two statistics at a 99% level
    result = replicate(shop, 10, seed=42, until="1 h", measures=MEASURES, level=0.99)
    print(result.summary_text())
    # --8<-- [end:measures]
    return result


def precision():
    # --8<-- [start:precision]
    from shop import shop

    from desflow import replicate

    WAIT = ["tasks.pack.wait_mean"]
    # As many replications as a half-width within 10% needs, 200 at most
    result = replicate(
        shop, 10, seed=42, until="1 h", measures=WAIT, precision=0.1, max_n=200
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


def drain():
    # --8<-- [start:drain]
    from shop import shop

    from desflow import ConsoleEgress

    # Every record of a 20-second run that drains, printed as JSON lines
    app = shop().add_egress(ConsoleEgress(format="json"))
    app.run(until=20, drain=True)
    # --8<-- [end:drain]


def warmup():
    # --8<-- [start:warmup]
    from shop import shop

    from desflow.analysis import find_warmup

    found = find_warmup(shop, ["tasks.pack.wait_mean"], seed=42, until="8 h")
    print(found.text())
    # --8<-- [end:warmup]
    return found
