"""The steps of `desflow discover` that look at a part of the log, or send it once: each
finds what the whole log gives."""

import random
import statistics
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from desflow.mining import links, numbers, payloads, tune
from desflow.mining.events import Activity
from desflow.mining.fields import ABSENT, Kind, Records, describe
from desflow.mining.links import Column, find_links
from desflow.mining.payloads import Places, Spot, Where

# Fits


def test_a_long_list_of_times_is_fitted_on_a_sample():
    draw = random.Random(4)
    values = [draw.expovariate(1 / 300) for _ in range(90_001)]
    sample = numbers._sample(values)
    assert len(sample) == 20_000 and set(sample) <= set(values)
    assert (min(sample), max(sample)) == (min(values), max(values))
    # In the order of the list, in which a fit looks for a trend
    place = {value: number for number, value in enumerate(values)}
    assert list(sample) == sorted(sample, key=place.__getitem__)
    shares = [0.1, 0.5, 0.9, 0.99]
    assert np.quantile(sample, shares) == pytest.approx(
        np.quantile(values, shares), rel=0.001
    )


def test_a_short_list_of_times_is_fitted_whole():
    values = [float(n % 7) for n in range(20_000)]
    assert numbers._sample(values) is values


def test_the_mean_of_a_fit_is_that_of_every_time(monkeypatch):
    fitted = []
    real = numbers.fit_column
    monkeypatch.setattr(
        numbers,
        "fit_column",
        lambda v, **more: fitted.append(len(v)) or real(v, **more),
    )
    draw = random.Random(5)
    values = [draw.expovariate(1 / 300) for _ in range(30_000)]
    found = numbers.fit_times(values)
    assert fitted == [20_000]
    assert found.count == 30_000
    assert found.mean == pytest.approx(statistics.fmean(values), rel=1e-12)
    assert found.settings["dist"] == "exponential"
    assert found.settings["mean"] == pytest.approx(300, rel=0.03)


# Tuning


class Pool:
    """Runs what is sent to the workers here, and keeps what was sent."""

    def __init__(self, folder):
        self.folder, self.sent, self.files = folder, [], []

    def map(self, work, paths, seeds):
        paths = list(paths)
        self.sent += paths
        self.files.append(sorted(each.name for each in self.folder.iterdir()))
        return list(map(work, paths, seeds))

    def shutdown(self, **_):
        pass


def test_a_trial_is_written_once_and_read_once_for_all_its_runs(monkeypatch):
    read, ran = [], []
    real = tune.pickle.load
    monkeypatch.setattr(
        tune.pickle, "load", lambda file: read.append(file.name) or real(file)
    )

    def distances(trial, seed):
        ran.append((trial.text, trial.log, seed))
        return {"order": float(seed)}

    monkeypatch.setattr(tune, "_distances", distances)
    tune._kept_trial.cache_clear()
    one = tune._Trial("one", {}, "the log", None)
    two = tune._Trial("two", {}, "the log", None)
    with tune._Runner(1, 99, lambda text: None) as runner:
        folder = Path(runner._folder.name)
        pool = runner._pool = Pool(folder)
        found = runner.run([one, two, one], 5)
        # The first run is made here, to say how long one takes
        assert len(pool.sent) == 9 and len(set(pool.sent)) == 2
        assert all(isinstance(each, str) for each in pool.sent)
        assert sorted(read) == sorted(set(pool.sent))
        seeds = runner._seeds[:5]
        assert [[each["order"] for each in runs] for runs in found] == [seeds] * 3
        assert Counter(ran) == Counter(
            (text, "the log", seed) for text in ("one", "two") for seed in seeds
        )
        # A log is large, so its file goes after the runs
        assert list(folder.iterdir()) == []
        runner.run([one], 7)
        assert [len(files) for files in pool.files] == [2, 1]
    assert not folder.exists()


# Fields that follow others


def columns_of(rows):
    records = Records([str(n) for n in range(len(rows))])
    return [
        Column(
            name,
            name,
            {},
            describe((name,), [row.get(name, ABSENT) for row in rows], records),
        )
        for name in rows[0]
    ]


@pytest.fixture
def compared(monkeypatch):
    """Counts the values that are compared to find a copy."""
    found = Counter()
    real = links._same

    def same(first, second):
        found["times"] += 1
        return real(first, second)

    monkeypatch.setattr(links, "_same", same)
    return found


def test_a_copy_is_found_and_another_column_is_left_after_a_few_records(compared):
    draw = random.Random(3)
    rows = [
        {"a": f"x{draw.randrange(10**9)}", "b": f"x{draw.randrange(10**9)}"}
        for _ in range(9000)
    ]
    for row in rows:
        row["c"] = row["b"]
    found = find_links(columns_of(rows))
    assert found.formulas[2].parts == (1,) and list(found.formulas) == [2]
    # A few for each of the three pairs, and all for the copy
    assert 9000 <= compared["times"] < 11_000


def test_a_column_that_is_a_copy_in_most_records_only_is_none(compared):
    """The comparison ends once too many records differ."""
    draw = random.Random(6)
    rows = [
        {"a": f"x{n}", "b": f"x{n}" if draw.random() < 0.95 else "other"}
        for n in range(6000)
    ]
    assert find_links(columns_of(rows)).formulas == {}
    assert compared["times"] < 3000


def test_a_copy_whose_few_differences_come_at_equal_steps_is_found():
    rows = [{"a": f"x{n}", "b": f"x{n if n % 100 else -n - 1}"} for n in range(30_000)]
    assert find_links(columns_of(rows)).formulas[1].parts == (0,)


def test_the_values_of_a_column_are_counted_once(monkeypatch):
    counted = Counter()
    real = links._rank

    def rank(columns, place):
        counted[place] += 1
        return real(columns, place)

    monkeypatch.setattr(links, "_rank", rank)
    draw = random.Random(1)
    rows = []
    for _ in range(2000):
        one = draw.choice("ab")
        row = {"one": one, "two": draw.random() < (0.9 if one == "a" else 0.1)}
        rows.append({**row, **{f"n{n}": draw.choice("pqrs") for n in range(6)}})
    found = find_links(columns_of(rows))
    assert found.follows[1].parent == 0
    assert set(counted) == set(range(8)) and set(counted.values()) == {1}


# Attributes before a record


@pytest.mark.parametrize("seed", range(20))
def test_the_value_before_a_record_is_the_last_one_with_an_earlier_time(seed):
    draw = random.Random(seed)
    held = {
        case: [(-1.0, 0.5)]
        + [
            (at, round(draw.uniform(0, 99), 3))
            for at in sorted(float(draw.randrange(50)) for _ in range(30))
        ]
        for case in "abc"
    }
    group = [
        Activity(draw.choice("abc"), "x", float(draw.randrange(55))) for _ in range(200)
    ]
    plain = [
        [value for at, value in held[each.case] if at < each.end][-1] for each in group
    ]
    spot = Spot("size", Where.STATE, "size", Kind.NUMBER, ("x",))
    records = Records([each.case for each in group])
    found = Places._before(SimpleNamespace(_held=lambda _: held), spot, group, records)
    assert list(found.field.raw) == plain
    assert found.text == "attr.size"


# References


def references(shares, monkeypatch):
    """The references found in a log where each `ship` record names the order of an
    earlier case, in this share of the records, and how often a value was looked up."""
    looked = Counter()

    class Made(dict):
        def get(self, key, default=None):
            looked["times"] += 1
            return super().get(key, default)

    real = payloads._source

    def source(*args):
        found = real(*args)
        if found is not None:
            object.__setattr__(found, "made", Made(found.made))
        return found

    monkeypatch.setattr(payloads, "_source", source)
    draw = random.Random(8)
    orders = [
        Activity(f"o{n}", "order", float(n), data={"order": f"ORD-{n:05d}"})
        for n in range(2000)
    ]
    ships = [
        Activity(
            f"s{n}",
            "ship",
            3000.0 + n,
            data={
                "ref": f"ORD-{draw.randrange(2000):05d}"
                if draw.random() < shares
                else f"OTHER-{n}"
            },
        )
        for n in range(2000)
    ]
    fields = [
        (
            Spot("order", Where.FIELD, "order", Kind.SEQUENCE, ("order",)),
            "order",
            orders,
        ),
        (Spot("ref", Where.FIELD, "ref", Kind.PATTERN, ("ship",)), "ship", ships),
    ]
    places = SimpleNamespace(fields=lambda: fields, of_cases=lambda tasks: [])
    found = payloads._References(places, {"order": "order", "ship": "ship"})
    return found._found, looked["times"]


def test_a_reference_with_a_few_other_values_is_found(monkeypatch):
    found, looked = references(0.97, monkeypatch)
    (reader, text) = found["ship", ("ref",)]
    assert (reader["gen"], reader["task"], reader["path"]) == (
        "lookup",
        "order",
        "order",
    )
    assert text == "order of order, of an earlier case"
    assert looked == 2000


def test_a_field_that_names_no_record_is_left_after_a_few_values(monkeypatch):
    found, looked = references(0.0, monkeypatch)
    assert found == {}
    # One in twenty may differ, which is 100 of the 2,000, and each field is compared
    # with the other
    assert looked < 250
