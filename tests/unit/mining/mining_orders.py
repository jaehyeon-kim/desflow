"""The rows of a small log of orders, for the tests that read one log from many places."""

import json
from datetime import datetime, timedelta, timezone

import numpy as np

from desflow.mining.discover import discover


def order_rows():
    """The activities of 60 orders. No two of them begin or end at one moment."""
    draw = np.random.default_rng(3)
    now = datetime(2026, 3, 2, 9, tzinfo=timezone.utc)
    rows = []
    for order in range(60):
        now += timedelta(seconds=int(draw.integers(200, 900)), microseconds=order + 1)
        begun = now
        for step, who in (("Pick", "pickers"), ("Pack", "packers")):
            ended = begun + timedelta(seconds=int(draw.integers(60, 300)))
            rows.append(
                {
                    "order_id": f"o{order}",
                    "step": step,
                    "begun": begun,
                    "ended": ended,
                    "who": who,
                    "amount": round(float(draw.gamma(4, 20)), 2),
                }
            )
            begun = ended + timedelta(seconds=1)
    return rows


COLUMNS = {
    "case": "order_id",
    "activity": "step",
    "start": "begun",
    "end": "ended",
    "resource": "who",
}


def as_lines(rows):
    """The rows as JSON Lines, with ISO 8601 times."""
    return "".join(json.dumps(row, default=str) + "\n" for row in rows)


def blueprint(log):
    """The blueprint that `discover` writes, with no name of its source."""
    return discover(log, source="the log", run=False).text
