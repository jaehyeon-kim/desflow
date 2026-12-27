"""When are the open cases of a corrected model done? Prints what the report of
desflow discover --open-at prints: the mean, the first and the last end of ten runs.

Run it with: python open_case_ends.py today.yaml
"""

import json
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timedelta

import yaml

RUNS = 10


def ends_of_a_run(model: str, seed: int) -> dict[str, datetime]:
    """The time of the last record of each case in one run."""
    command = ["desflow", "run", model, "--seed", str(seed), "--stdout"]
    done = subprocess.run(command, capture_output=True, text=True, check=True)
    ends = {}
    for line in done.stdout.splitlines():
        record = json.loads(line)
        if record["stream_type"] == "event":
            ends[record["key"]] = datetime.fromisoformat(record["timestamp"])
    return ends


def main(model: str) -> None:
    with open(model, encoding="utf-8") as file:
        entities = yaml.safe_load(file)["start_state"]["entities"]
    ends = defaultdict(list)
    for seed in range(1, RUNS + 1):
        for case, end in ends_of_a_run(model, seed).items():
            ends[case].append(end)
    print(f"{'Case':<12}{'Expected End':<18}{'Earliest':<18}Latest")
    for case in (entity["key"] for entity in entities):
        found = ends[case]
        if not found:
            print(f"{case:<12}no record in these runs")
            continue
        later = sum((end - min(found) for end in found), timedelta())
        mean = min(found) + later / len(found)
        times = (mean, min(found), max(found))
        print(f"{case:<12}" + "  ".join(f"{time:%Y-%m-%d %H:%M}" for time in times))


if __name__ == "__main__":
    main(sys.argv[1])
