"""The distances between the fields of two logs."""

import random
from dataclasses import replace

import pytest

from desflow.mining import Activity, EventLog, compare_logs
from desflow.mining.fields import Kind, Records, describe
from desflow.mining.field_distances import distance
from mining_clinic import clinic_log


def log_of(rows, activity="Pay"):
    return EventLog(
        tuple(
            Activity(str(n), activity, n * 100.0, data=data)
            for n, data in enumerate(rows)
        )
    )


def fields(first, second):
    """The rows for fields by the name that the table gives them."""
    return {
        each.title.removeprefix("field "): each
        for each in compare_logs(first, second).measures
        if each.field is not None
    }


def apart(first, second):
    parts = [
        describe(("x",), each, Records([str(n) for n in range(len(each))]))
        for each in (first, second)
    ]
    return distance(*parts)


@pytest.mark.parametrize(
    "first, second, expected",
    [
        (["a"] * 60 + ["b"] * 40, ["a"] * 30 + ["b"] * 70, 0.3),
        (["a"] * 50 + ["b"] * 50, ["c"] * 100, 1.0),
        ([True] * 50 + [False] * 50, [True] * 100, 0.5),
        ([n + 0.5 for n in range(100)], [n + 50.5 for n in range(100)], 0.5),
        # Null counts as a value
        (
            [n + 0.5 for n in range(100)],
            [None] * 25 + [n + 0.5 for n in range(75)],
            0.25,
        ),
        # One log has the names and the other has labels
        (
            ["Ann Lee"] * 70 + ["Bob Ray"] * 30,
            ["person_2"] * 30 + ["person_1"] * 70,
            0.0,
        ),
    ],
    ids=["shares", "nothing in common", "truth", "numbers", "null", "labels"],
)
def test_a_distance_is_the_known_one(first, second, expected):
    worker = "worker" if "Ann Lee" in first else "x"
    parts = [
        describe((worker,), each, Records([str(n) for n in range(len(each))]))
        for each in (first, second)
    ]
    assert distance(*parts) == pytest.approx(expected, abs=0.011)


def test_identifiers_are_compared_by_how_many_are_different():
    different = [f"ab-{n}-{n * 7919 % 1000}" for n in range(100)]
    assert apart(different, [each + "9" for each in different]) == 0
    assert apart(different, different[:50] * 2) == pytest.approx(0.5)


def test_a_log_has_no_distance_from_itself_and_little_from_another_run():
    log = clinic_log()
    assert all(each.distance == 0 for each in fields(log, log).values())
    again = fields(log, clinic_log(seed=12))
    assert max(each.distance for each in again.values()) < 0.15
    assert {"Register.amount by tier", "Register.address.postcode by address.city"} <= {
        *again
    }


def test_a_lost_dependency_shows_only_in_the_row_that_follows():
    rng = random.Random(1)
    rows = [
        {"city": city, "code": city.lower() * 2}
        for city in (rng.choice("ABC") for _ in range(900))
    ]
    codes = [row["code"] for row in rows]
    rng.shuffle(codes)
    mixed = [{**row, "code": code} for row, code in zip(rows, codes, strict=True)]
    found = fields(log_of(rows), log_of(mixed))
    followed = [each for each in found.values() if each.follows]
    assert found["Pay.city"].distance == found["Pay.code"].distance == 0
    assert len(followed) == 1 and followed[0].distance > 0.5


def test_a_broken_formula_shows():
    rng = random.Random(2)
    rows = [{"n": rng.randrange(1, 60), "price": rng.uniform(1, 9)} for _ in range(300)]
    right = [{**row, "total": row["n"] * row["price"]} for row in rows]
    wrong = [{**row, "total": row["n"] * row["price"] + 1} for row in rows]
    (row,) = [
        each for each in fields(log_of(right), log_of(wrong)).values() if each.follows
    ]
    assert row.distance == 1


def test_a_field_of_one_log_only_is_named():
    found = fields(log_of([{"a": 1, "b": 2}] * 9), log_of([{"a": 1, "c": 2}] * 9))
    assert found["Pay.b"].reason == "only the first log has it"
    assert found["Pay.c"].reason == "only the second log has it"


def test_the_table_shows_the_fields_farthest_from_their_noise():
    first = [{f"f{n}": "ab"[(row + n) % 2] for n in range(15)} for row in range(100)]
    second = [{**row, "f7": "z"} for row in first]
    found = compare_logs(log_of(first), log_of(second))
    lines = [line for line in found.text().splitlines() if line.startswith("field ")]
    assert len(lines) == 10 and lines[0].startswith("field Pay.f7")
    assert "more rows for fields are nearer to their noise" in found.text()
    assert "field " not in found.text(0)
    assert found.text(None).count("\nfield ") == len(
        fields(log_of(first), log_of(second))
    )


def test_a_personal_column_can_be_compared_with_a_run_of_its_model():
    log = clinic_log()
    renamed = replace(
        log,
        activities=tuple(
            replace(each, data={k: v for k, v in each.data.items() if k == "worker"})
            for each in log.activities
        ),
    )
    assert fields(renamed, renamed)["worker"].distance == 0


def test_a_name_that_becomes_a_list_is_another_value():
    records = Records([str(number) for number in range(100)])
    names = [f"person_{number % 2 + 1}" for number in range(100)]
    first = describe(("who",), names, records)
    second = describe(("who",), [[each] for each in names], records)
    assert distance(replace(first, kind=Kind.LABEL), second) == 0
