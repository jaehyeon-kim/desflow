"""How busy, how long and how much work the cases of a log are. The pages on Discover and
Fit compare a log with a run in these measures, and a test reads them from both.

To print them: python log_facts.py shop_log.csv changed_log UTC
"""

import sys
from collections import Counter
from datetime import datetime
from statistics import mean, median, quantiles
from zoneinfo import ZoneInfo

from desflow.mining import read_log


def facts(path: str, zone: ZoneInfo) -> dict[str, float]:
    """The measures of one log."""
    log = read_log(path, zone=zone)
    cases = log.cases().values()
    work = [
        (step.end - step.start) / 60
        for step in log.activities
        if step.start is not None
    ]
    last = max(min(step.arrived for step in case) for case in cases)

    def a_day(moments: list[float]) -> float:
        """The usual number on a working day, which a holiday does not change."""
        days = Counter(datetime.fromtimestamp(each, zone).date() for each in moments)
        return median(count for day, count in days.items() if day.weekday() < 5)

    came = [min(step.arrived for step in case) for case in cases]
    hours = [
        (max(step.end for step in case) - start) / 3600
        for case, start in zip(cases, came)
    ]
    waited = sum(hours) - sum(work) / 60
    return {
        "cases a working day": a_day(came),
        # Until the last case came, because the last steps of some come much later
        "steps a working day": a_day(
            [
                step.start
                for step in log.activities
                if step.start is not None and step.start <= last
            ]
        ),
        "steps a case": len(work) / len(cases),
        "minutes of work a step, mean": mean(work),
        "minutes of work a step, median": median(work),
        "hours from first to last, mean": mean(hours),
        "hours from first to last, median": median(hours),
        "hours from first to last, nine in ten": quantiles(hours, n=10)[-1],
        "hours without work, mean": waited / len(cases),
    }


if __name__ == "__main__":
    *paths, zone = sys.argv[1:]
    found = [facts(path, ZoneInfo(zone)) for path in paths]
    print(f"{'':39}" + "".join(f"{path:>22}" for path in paths))
    for name in found[0]:
        print(f"{name:39}" + "".join(f"{each[name]:22.2f}" for each in found))
