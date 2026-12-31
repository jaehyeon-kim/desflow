"""Records a second of a split, `desflow run --split`, with Kafka.

`python benchmarks/split.py` measures two models of the docs. The runs of the first, the shop
of `sinks.py`, share nothing: it is measured in JSON and Avro, and its one run is the row of
YAML there. The runs of the second, the shop of Runs That Share Data, share a status and a
stock: it is measured in JSON, with one run, in the three forms, and with several windows.

`--store redis://user:password@127.0.0.1:6379/0` adds the second model with runs that are
started one by one and pass their changes through that Redis, as on several computers. Here
all are on one computer.

Every run writes to one topic with one partition, with the settings of `sinks.py`. As there,
the speed comes from a short and a long job, each the fastest of its rounds: the difference
in records divided by the difference in seconds, so the time to start does not count.
`odctl up kafka-lite valkey` starts the services.
"""

import argparse
import asyncio
import json
import os
import random
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, NamedTuple, Tuple

import sinks

SNIPPETS = Path(__file__).resolve().parents[1] / "docs" / "snippets"
SHARED = {
    "YAML": SNIPPETS / "yaml" / "runs_in_step.yaml",
    "Builder": SNIPPETS / "guides" / "runs_in_step.py",
    "Low-level": SNIPPETS / "guides" / "runs_in_step_low_level.py",
}
QUEUES = SNIPPETS / "yaml" / "performance_shop.yaml"
QUEUES_RUN = """run:
  until: 1 h
  split: {runs: 4, window: 1 hour, own: [resources.packers, resources.shippers]}

"""
FILES = 'ParquetStorageEgress(default_path=f"{OUT}/records.parquet")'
# The simulated seconds of a short and a long job. The shop with queues makes about six
# records in a second and the shop that shares data one, so their numbers of records agree
QUEUES_LENGTHS = (sinks.SHORT_STEADY, sinks.LONG_STEADY)
SHARED_LENGTHS = (13 * 86_400, 52 * 86_400)
TOPICS = {"JSON": "speed_split_json", "Avro": "speed_split_avro"}


class Case(NamedTuple):
    """A split that is measured."""

    model: Path
    runs: int
    lengths: Tuple[int, int] = SHARED_LENGTHS
    window: str = ""
    topic: str = TOPICS["JSON"]
    # The Redis through which the runs pass their changes, each a command of its own
    store: str = ""


def replaced(text: str, old: str, new: str, times: int = 1) -> str:
    """A model with one part changed."""
    if text.count(old) != times:
        raise SystemExit(f"{old!r} is not {times} times in the model")
    return text.replace(old, new)


def with_kafka(folder: Path) -> Dict[str, Path]:
    """The models, written with Kafka as their only sink."""
    found = {}
    for form, topic in TOPICS.items():
        config: Dict[str, Any] = {
            "bootstrap_servers": sinks.KAFKA,
            "event_topic": topic,
        }
        if form == "Avro":
            config["serializer"] = {
                "type": "confluent_avro",
                "registry_url": sinks.REGISTRY,
                "schema": json.dumps(sinks.AVRO),
            }
        egress = f"egress: {json.dumps([{'type': 'Kafka', 'config': config}])}\n"
        found[f"queues, {form}"] = folder / f"queues_{form.lower()}.yaml"
        text = replaced(QUEUES.read_text(), "run: {until: 1 h}", QUEUES_RUN + egress)
        found[f"queues, {form}"].write_text(text)
        if form == "JSON":
            text = SHARED["YAML"].read_text()
            found["YAML"] = folder / "shared.yaml"
            found["YAML"].write_text(text[: text.index("\negress:") + 1] + egress)
    sink = f"KafkaEgress({sinks.KAFKA!r}, event_topic={TOPICS['JSON']!r})"
    for form in ("Builder", "Low-level"):
        text = replaced(SHARED[form].read_text(), FILES, sink)
        text = replaced(text, "ParquetStorageEgress", "KafkaEgress")
        found[form] = folder / SHARED[form].name
        found[form].write_text(replaced(text, ", batch_size=10000", ""))
    return found


def cases(models: Dict[str, Path], store: str) -> Dict[str, Case]:
    """Every split that is measured, by its name."""
    found = {}
    for form, topic in TOPICS.items():
        for runs in (4, 8):
            model = models[f"queues, {form}"]
            case = Case(model, runs, QUEUES_LENGTHS, topic=topic)
            found[f"nothing shared, {form}, {runs} runs"] = case
    yaml = models["YAML"]
    found["shared, YAML, 1 run"] = Case(yaml, 1)
    for form in SHARED:
        for runs in (4, 8):
            found[f"shared, {form}, {runs} runs"] = Case(models[form], runs)
    for window in ("1 min", "10 min", "1 day"):
        for runs in (4, 8):
            case = Case(yaml, runs, window=window)
            found[f"shared, YAML, {runs} runs, window {window}"] = case
    if store:
        for runs in (4, 8):
            case = Case(yaml, runs, store=store)
            found[f"shared, YAML, {runs} runs, through Redis"] = case
    return found


async def new_topic(name: str) -> None:
    """An empty topic with one partition, which the runs of a split all write to."""
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    from aiokafka.errors import TopicAlreadyExistsError

    admin = AIOKafkaAdminClient(bootstrap_servers=sinks.KAFKA)
    await admin.start()
    try:
        await admin.delete_topics([name])
        while True:
            made = await admin.create_topics([NewTopic(name, 1, 1)])
            code = made.topic_errors[0][1]
            if code != TopicAlreadyExistsError.errno:
                break
            await asyncio.sleep(0.05)
    finally:
        await admin.close()
    if code:
        raise SystemExit(f"Kafka did not make {name}, error {code}")


async def records_in(name: str) -> int:
    """The number of records in a topic with one partition."""
    from aiokafka import AIOKafkaConsumer, TopicPartition

    consumer = AIOKafkaConsumer(bootstrap_servers=sinks.KAFKA)
    await consumer.start()
    try:
        return next(
            iter((await consumer.end_offsets([TopicPartition(name, 0)])).values())
        )
    finally:
        await consumer.stop()


def run(case: Case, until: int, folder: Path) -> Tuple[float, int]:
    """The seconds of a job from its start to its end, and its records."""
    asyncio.run(new_topic(case.topic))
    command = [str(Path(sys.executable).with_name("desflow")), "run", str(case.model)]
    command += ["--until", f"{until} s", "--split", str(case.runs)]
    if case.window:
        command += ["--window", case.window]
    commands = [command]
    if case.store:
        name = ["--job", uuid.uuid4().hex, "--store", case.store]
        commands = [[*command, "--part", str(n + 1), *name] for n in range(case.runs)]
    started = time.perf_counter()
    jobs = [
        subprocess.Popen(
            command,
            cwd=folder,
            env=dict(os.environ),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        for command in commands
    ]
    errors = [job.communicate()[1] for job in jobs]
    seconds = time.perf_counter() - started
    for job, error in zip(jobs, errors):
        if job.returncode:
            raise SystemExit(f"desflow run ended with {job.returncode}: {error}")
    return seconds, asyncio.run(records_in(case.topic))


def main() -> None:
    parser = argparse.ArgumentParser(description="Records a second of a split.")
    parser.add_argument("--rounds", type=int, default=5, help="runs of each job")
    parser.add_argument(
        "--store", default="", help="a Redis, to add a split through it"
    )
    given = parser.parse_args()
    took: Dict[Tuple[str, int], List[Tuple[float, int]]] = {}
    with tempfile.TemporaryDirectory(prefix="desflow-split-") as name:
        folder = Path(name)
        found = cases(with_kafka(folder), given.store)
        for _ in range(given.rounds):
            jobs = [(case, until) for case in found for until in found[case].lengths]
            # In a new order in each round, so that no job always follows the same one
            random.shuffle(jobs)
            for case, until in jobs:
                result = run(found[case], until, folder)
                took.setdefault((case, until), []).append(result)
    print("| Split | Records a second |")
    print("|---|---|")
    for case in found:
        short, long = (min(took[case, until]) for until in found[case].lengths)
        print(f"| {case} | {(long[1] - short[1]) / (long[0] - short[0]):,.0f} |")
    print("\nSeconds of each round, by the number of records:\n")
    for case in found:
        for until in found[case].lengths:
            rounds = " ".join(f"{seconds:.2f}" for seconds, _ in took[case, until])
            print(f"- {case}, {took[case, until][0][1]:,}: {rounds}")


if __name__ == "__main__":
    main()
