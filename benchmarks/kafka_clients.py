"""Records a second that Kafka's clients send without a model.

`python benchmarks/kafka_clients.py` keeps the records of the shop of `sinks.py` in memory
and sends them to the topic `speed_plain` of the Kafka that `odctl up kafka-lite` starts.
The Python client is the SimPy program of `sinks.py` without the simulation: the same queue,
the same second process, and the same code that encodes each record while it sends, in JSON
and in Avro. Kafka's own `kafka-producer-perf-test` sends the
same records in the same order, with their keys, and encodes each one as JSON while it sends:
`EncodeRecords.java` adds that to the tool, which can send only finished bytes by itself.

`--rounds <number>` sets how often each one runs. The producers have the same settings, and
the speed is measured as in `sinks.py`: from a short and a long run, with the least time of
each. All run on this computer and reach Kafka at the same address. The tool is a Java
program: it needs a JDK of version 17 or later, and its files are copied from the container
of Kafka.
"""

import argparse
import asyncio
import gc
import os
import queue
import random
import re
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

import orjson
import sinks

CONTAINER = "kafka"
# The settings of `sinks.send_to_kafka`, by the names of the Java client. The Python client
# sends one batch of a partition at a time. All compress at level 3 of lz4
PROPERTIES = (
    "linger.ms=10",
    "compression.type=lz4",
    "compression.lz4.level=3",
    "batch.size=131072",
    "acks=1",
    "enable.idempotence=false",
    "max.in.flight.requests.per.connection=1",
)
PYTHON, TOOL = "Python client", "kafka-producer-perf-test"
CASES = ((PYTHON, "JSON"), (PYTHON, "Avro"), (TOOL, "JSON"))


def records_of(until: float) -> List[Dict[str, Any]]:
    """The records of the shop."""
    found: List[Dict[str, Any]] = []

    async def keep(records: Any) -> None:
        async for batch in sinks.batches(records):
            found.extend(batch)

    sinks.CLIENTS["keep"] = keep
    sinks.run_plain("keep", until)
    return found


async def new_topic() -> None:
    """An empty topic with one partition and one replica."""
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    from aiokafka.errors import TopicAlreadyExistsError

    admin = AIOKafkaAdminClient(bootstrap_servers=sinks.KAFKA)
    await admin.start()
    await admin.delete_topics(["speed_plain"])
    while True:
        made = await admin.create_topics([NewTopic("speed_plain", 1, 1)])
        code = made.topic_errors[0][1]
        if code != TopicAlreadyExistsError.errno:
            break
        await asyncio.sleep(0.05)
    await admin.close()
    if code:
        raise RuntimeError(f"Kafka did not make speed_plain, error {code}")


def send(records: List[Dict[str, Any]], name: str) -> float:
    """The seconds until Kafka has the records. They go the way of the SimPy program in
    `sinks.run_plain`: in batches of 500 through its queue to the client of the sink, which
    encodes and sends them in a second process. Only the simulation is left out."""
    waiting: "queue.Queue[Any]" = queue.Queue(2_000)
    failed: List[BaseException] = []

    def work() -> None:
        try:
            asyncio.run(sinks.CLIENTS[name](waiting))
        except BaseException as error:
            failed.append(error)
            raise

    before = sys.getswitchinterval()
    sys.setswitchinterval(0.0005)
    try:
        started = time.perf_counter()
        sender = threading.Thread(target=work, daemon=True)
        sender.start()
        for first in range(0, len(records) + 500, 500):
            while True:
                if failed:
                    raise RuntimeError("the Python client failed") from failed[0]
                try:
                    # Nothing is left after the last record, which ends the client
                    waiting.put(records[first : first + 500] or None, timeout=1)
                    break
                except queue.Full:
                    continue
        sender.join()
        seconds = time.perf_counter() - started
    finally:
        sys.setswitchinterval(before)
    if failed:
        raise RuntimeError("the Python client failed") from failed[0]
    return seconds


def run_program(folder: Path, name: str, *options: str) -> str:
    """What one of Kafka's own programs prints."""
    done = subprocess.run(
        [str(folder / "kafka" / "bin" / name), *options],
        # EncodeRecords holds the records in memory, as the Python client does
        env={
            **os.environ,
            "KAFKA_HEAP_OPTS": "-Xms12g -Xmx12g",
            "CLASSPATH": str(folder),
        },
        capture_output=True,
        text=True,
    )
    if done.returncode:
        raise SystemExit(f"{name} failed: {done.stderr or done.stdout}")
    return done.stdout


def stored_bytes(folder: Path) -> int:
    """The size of the topic in the files of Kafka, compressed as it was sent."""
    options = ["--bootstrap-server", sinks.KAFKA, "--describe"]
    options += ["--topic-list", "speed_plain"]
    printed = run_program(folder, "kafka-log-dirs.sh", *options)
    return sum(int(size) for size in re.findall(r'"size":(\d+)', printed))


def run_tool(folder: Path, number: int) -> str:
    """What Kafka's tool prints after it has sent this number of records."""
    options = ["--topic", "speed_plain", "--num-records", str(number)]
    options += ["--payload-monotonic", "--throughput", "-1"]
    options += ["--command-property", f"bootstrap.servers={sinks.KAFKA}", *PROPERTIES]
    options += ["interceptor.classes=EncodeRecords"]
    options += [f"records.file={folder / 'records.jsonl'}"]
    return run_program(folder, "kafka-producer-perf-test.sh", *options)


def compile_encoder(folder: Path) -> None:
    """Compiles `EncodeRecords.java` with the libraries of Kafka."""
    java = os.environ.get("JAVA_HOME")
    done = subprocess.run(
        [
            str(Path(java) / "bin" / "javac") if java else "javac",
            *("-cp", f"{folder}/kafka/libs/*", "-d", str(folder)),
            str(Path(__file__).with_name("EncodeRecords.java")),
        ]
    )
    if done.returncode:
        raise SystemExit("javac could not compile EncodeRecords.java")


def seconds_of(printed: str, number: int) -> float:
    """The seconds of a run of the tool, from the speed in its last line."""
    found = re.findall(rf"^{number} records sent, ([\d.]+) records/sec", printed, re.M)
    if not found:
        raise SystemExit(f"Kafka's tool printed no speed: {printed}")
    return number / float(found[-1])


def main() -> None:
    parser = argparse.ArgumentParser(description="Records a second without a model.")
    parser.add_argument("--rounds", type=int, default=sinks.ROUNDS)
    rounds = parser.parse_args().rounds
    with tempfile.TemporaryDirectory(prefix="desflow-speed-") as name:
        folder = Path(name)
        source = f"{CONTAINER}:/opt/kafka"
        copy = ["docker", "cp", "--quiet", source, name]
        if subprocess.run(copy).returncode:
            raise SystemExit("start Kafka first: uvx odctl up kafka-lite")
        measure(folder, rounds)


def measure(folder: Path, rounds: int) -> None:
    """Runs each program in turns, and prints its speed."""
    compile_encoder(folder)
    records = records_of(sinks.LONG_STEADY)
    long = len(records)
    short = sinks.run_plain("none", sinks.SHORT_STEADY)[1]
    encoders: Dict[str, Any] = {"JSON": orjson.dumps, "Avro": sinks.avro_encoder()}
    names = {"JSON": "kafka", "Avro": "kafka-avro"}
    lines = b"\n".join(orjson.dumps(record) for record in records)
    (folder / "records.jsonl").write_bytes(lines)
    took: Dict[Tuple[str, str, int], List[float]] = {}
    stored: Dict[Tuple[str, str], float] = {}
    for _ in range(rounds):
        runs = [(*case, number) for case in CASES for number in (short, long)]
        random.shuffle(runs)
        for program, form, number in runs:
            asyncio.run(new_topic())
            gc.collect()
            gc.freeze()
            if program == TOOL:
                seconds = seconds_of(run_tool(folder, number), number)
            else:
                seconds = send(records[:number], names[form])
            gc.unfreeze()
            took.setdefault((program, form, number), []).append(seconds)
            if number == long and (program, form) not in stored:
                stored[program, form] = stored_bytes(folder) / long

    speeds = {
        case: (long - short) / (min(took[(*case, long)]) - min(took[(*case, short)]))
        for case in CASES
    }
    print("| Without a model | JSON | Avro |")
    print("|---|---|---|")
    print(
        f"| {PYTHON} | {speeds[PYTHON, 'JSON']:,.0f} | {speeds[PYTHON, 'Avro']:,.0f} |"
    )
    print(f"| {TOOL} | {speeds[TOOL, 'JSON']:,.0f} | - |")
    print(f"\nSeconds of each round, for {short:,} and {long:,} records:\n")
    for (program, form, number), rounds_ in sorted(took.items()):
        times = " ".join(f"{one:.3f}" for one in rounds_)
        print(f"- {program}, {form}, {number:,}: {times}")
    print("\nBytes of a record, before and after the compression:\n")
    for (program, form), bytes_ in stored.items():
        size = sum(len(encoders[form](record)) for record in records) / long
        print(f"- {program}, {form}: {size:.0f}, {bytes_:.0f}")


if __name__ == "__main__":
    main()
