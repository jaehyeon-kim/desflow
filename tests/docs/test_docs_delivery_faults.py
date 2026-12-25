"""The Delivery Faults page states what its example's pipeline lacks and gets twice."""

import collections
import json
import re
from pathlib import Path

from desflow import SimulationContext

ROOT = Path(__file__).resolve().parents[2]
PAGE = ROOT / "docs/user-guide/live-runs-and-connectors/delivery-faults.md"


def _packed(folder, name):
    lines = [
        line
        for file in (folder / "data/faults").glob(f"{name}_*.jsonl")
        for line in file.read_text(encoding="utf-8").splitlines()
    ]
    records = [json.loads(line) for line in lines]
    return [r for r in records if r.get("event_type") == "order_packed"]


def test_the_page_states_the_faults_of_its_example(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    SimulationContext.from_yaml(ROOT / "examples/yaml/faults.yaml").run(until=3600)
    sent, received = _packed(tmp_path, "sent"), _packed(tmp_path, "received")
    times = collections.Counter(record["key"] for record in received)
    counts = [
        len(sent),
        len({record["key"] for record in sent} - set(times)),
        sum(record["weight"] is None for record in received),
        sum(number > 1 for number in times.values()),
    ]
    text = PAGE.read_text(encoding="utf-8")
    stated = re.search(
        r"receive ([\d,]+) packed orders\. (\d+) of them are missing, (\d+) have no "
        r"weight, and (\d+) come more than once",
        text,
    )
    assert [int(number.replace(",", "")) for number in stated.groups()] == counts
