"""Values and names that few cases of a log have, and the ends of its numbers."""

import json
import re

import pytest

pytest.importorskip("scipy")

import numpy as np  # noqa: E402

from desflow.mining.compare import compare_logs  # noqa: E402
from desflow.mining.discover import discover  # noqa: E402
from desflow.mining.events import Activity, EventLog  # noqa: E402
from desflow.mining.generators import number_generator  # noqa: E402


def log_of(rows, nulls=True):
    """A log with one activity in each case."""
    return EventLog(
        tuple(
            Activity(f"c{n}", "sell", 60.0 * n + 30, start=60.0 * n, data=row)
            for n, row in enumerate(rows)
        ),
        nulls=nulls,
    )


def written(rows, **given):
    return discover(log_of(rows, **given), run=False)


def spread(low, high, decimals, size, seed):
    """Numbers drawn evenly, with the ends in fewer than 5 cases each."""
    rng = np.random.default_rng(seed)
    step = 10**-decimals
    inside = rng.uniform(low + step, high - step, size - 2).round(decimals)
    values = [low, *inside.tolist(), high]
    return [int(v) if decimals == 0 else float(v) for v in values]


@pytest.mark.parametrize("low, high, decimals", [(0, 100, 0), (0, 1, 2), (0, 100, 1)])
@pytest.mark.parametrize("seed", range(6))
def test_a_share_and_a_percentage_keep_their_ends(low, high, decimals, seed):
    values = spread(low, high, decimals, 400, seed)
    found = number_generator(
        values, list(map(str, range(400))), decimals, decimals == 0
    )
    numbers = [float(n) for n in re.findall(r"-?\d+\.?\d*", json.dumps(found))]
    assert max(numbers) <= max(high, 400)  # a weight or a count can be larger
    ends = found.get("bounds") or [found.get("low"), found.get("high")]
    if "edges" in found:
        ends = [found["edges"][0], found["edges"][-1]]
    assert ends == [low, high]


@pytest.mark.parametrize("seed", range(6))
def test_a_rare_end_is_not_written_and_few_numbers_are_drawn_beyond_it(seed):
    values = spread(200, 700, 0, 400, seed)
    found = number_generator(values, list(map(str, range(400))), 0, True)
    ends = found.get("bounds") or [found["edges"][0], found["edges"][-1]]
    assert ends[0] < 200 and ends[1] > 700
    assert (200 - ends[0]) + (ends[1] - 700) <= 0.02 * 500


@pytest.mark.parametrize("value", [97, -4200, 0.5, 10])
def test_a_number_that_one_case_has_is_not_copied(value):
    rows = [{"total": n % 7} for n in range(60)]
    rows[30]["odd"] = rows[31]["odd"] = value
    for n in range(40, 45):
        rows[n]["odd"] = value
    shared = written(rows)
    assert str(value) in shared.text
    for n in range(40, 45):
        del rows[n]["odd"]
    # A table writes every name, so the field is there without its number
    alone = written(rows, nulls=False)
    assert "odd" in alone.text
    assert not re.search(rf"value: {value}\b", alone.text)


def test_a_column_that_few_cases_have_is_not_named():
    rows = [{"total": n % 7} for n in range(60)]
    rows[3]["custom_janedoe"] = rows[4]["custom_janedoe"] = "x"
    found = written(rows)
    assert "janedoe" not in found.text
    assert not any("janedoe" in row.name for row in found.payloads.rows)
    assert any("1 column of the log is in too few cases" in n for n in found.notes)
    assert "custom_janedoe" in written(rows, nulls=False).text
    # In a small log each case can have it, and it then names nobody
    assert "total" in written(rows[:3]).text


def test_a_mapping_that_is_null_for_one_category_stays_so():
    rows = [
        {"seg": "b2b", "deep": {"v": n % 2}} if n % 3 else {"seg": "b2c", "deep": None}
        for n in range(300)
    ]
    found = written(rows)
    deep = found.blueprint["tasks"]["sell"]["payload"]["deep"]
    assert deep["gen"] == "switch" and deep["cases"] == {"b2c": None}
    assert "null_rate" not in deep
    (row,) = [row for row in found.payloads.rows if row.name == "deep"]
    assert row.notes == ("null when seg is b2c",)
    simulated = discover(log_of(rows)).comparison
    assert not any(
        m.distance and m.distance > 0.2 for m in simulated.measures if m.field
    )


def test_null_and_absent_are_the_same_beside_a_table():
    rows = [{"note": "a" if n % 2 else None} for n in range(100)]
    without = [{k: v for k, v in row.items() if v is not None} for row in rows]
    apart = compare_logs(log_of(rows), log_of(without, nulls=False))
    assert [m.distance for m in apart.measures if m.field] == [0.0]
    # Two logs that can both have null are not the same
    apart = compare_logs(log_of(rows), log_of(without))
    assert [m.distance for m in apart.measures if m.field] != [0.0]


def test_fields_that_were_left_out_are_not_compared():
    rows = [{"total": n % 7} for n in range(60)]
    found = discover(log_of(rows), payloads=False)
    assert not any(each.field for each in found.comparison.measures)
    second = [{"other": n % 7} for n in range(60)]
    text = compare_logs(log_of(rows), log_of(second)).text(1)
    assert "1 more fields were not compared." in text and "noise." not in text
