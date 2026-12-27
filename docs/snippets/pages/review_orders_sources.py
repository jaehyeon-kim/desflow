"""Other sources for the shop of review_orders.py: a program over Kafka, and a log.

Run it with: python review_orders_sources.py. The functions with Kafka need a broker.
"""

import contextlib
import tempfile
from pathlib import Path


def kafka():
    # --8<-- [start:kafka]
    from review_orders import shop

    from desflow import KafkaDecisions

    source = KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")
    shop(source).run()
    # --8<-- [end:kafka]


def low_level_kafka():
    # --8<-- [start:low-level-kafka]
    from review_orders_low_level import run

    from desflow import KafkaDecisions

    source = KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")
    run(source)
    # --8<-- [end:low-level-kafka]


def log():
    # --8<-- [start:log]
    from review_orders import shop

    from desflow import DecisionLog

    shop(DecisionLog("review_orders_log.jsonl")).run()
    # --8<-- [end:log]


def low_level_log():
    # --8<-- [start:low-level-log]
    from review_orders_low_level import run

    from desflow import DecisionLog

    run(DecisionLog("review_orders_log.jsonl"))
    # --8<-- [end:low-level-log]


if __name__ == "__main__":
    from review_orders import review, shop

    from desflow import PythonDecisions

    with tempfile.TemporaryDirectory() as folder, contextlib.chdir(folder):
        with (
            Path("review_orders_log.jsonl").open("w") as file,
            contextlib.redirect_stdout(file),
        ):
            shop(PythonDecisions(review)).run()
        log()
        low_level_log()
