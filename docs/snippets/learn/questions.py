"""The questions that the Learn pages ask with a command, asked in Python of the builder
shops of those pages. tests/docs/test_docs_learn_commands.py runs each function."""


def ten_runs():
    # --8<-- [start:ten-runs]
    from trusting_results import shop

    from desflow import replicate

    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT)
    print(result.summary_text())
    # --8<-- [end:ten-runs]


def precision():
    # --8<-- [start:precision]
    from trusting_results import shop

    from desflow import replicate

    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT, precision=0.1)
    print(result.summary_text())
    # --8<-- [end:precision]


def warmup():
    # --8<-- [start:warmup]
    from trusting_results import shop

    from desflow.analysis import find_warmup

    MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
    found = find_warmup(shop, MEASURES, seed=42, until="1 h")
    print(found.text())
    # --8<-- [end:warmup]


def complete_warmup():
    # --8<-- [start:complete-warmup]
    from complete_model import shop

    from desflow.analysis import find_warmup

    MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
    found = find_warmup(shop, MEASURES, seed=42, until="1 h")
    print(found.text())
    # --8<-- [end:complete-warmup]


def forty_hours():
    # --8<-- [start:forty-hours]
    from choosing_inputs import shop

    from desflow import replicate

    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(
        lambda: shop("constant"), 40, seed=42, until="1 h", measures=WAIT
    )
    print(result.summary_text())
    # --8<-- [end:forty-hours]
