"""The fields of a payload are found again from a log whose blueprint is known."""

import csv
import json
import math
import random
import re
from dataclasses import replace
from datetime import datetime, timezone

import numpy as np
import pytest
from mining_clinic import clinic_log

from desflow.blueprint.loader import read_plain
from desflow.mining import Activity, EventLog, read_log
from desflow.mining.blueprint import simulate
from desflow.mining.discover import discover
from desflow.mining.fields import ABSENT, Kind, Records, describe, typed
from desflow.mining.generators import _var_names, number_generator
from desflow.mining.links import Column, find_links
from desflow.mining.payloads import check_copied
from desflow.mining.report import report


@pytest.fixture(scope="module")
def log():
    return clinic_log()


@pytest.fixture(scope="module")
def found(log):
    return discover(log, run=False)


@pytest.fixture(scope="module")
def blueprint(found):
    return read_plain(found.text)


@pytest.fixture(scope="module")
def simulated(found):
    return simulate(found.text, timezone.utc, 5)


def values(log, activity, column):
    return [
        each.data[column]
        for each in log.activities
        if each.name == activity and each.data.get(column) is not None
    ]


def near(share, expected, count):
    """Whether a share is within three standard errors."""
    return abs(share - expected) <= 3 * math.sqrt(expected * (1 - expected) / count)


# The kinds


def test_each_field_gets_its_generator(blueprint):
    register = blueprint["tasks"]["register"]["payload"]
    plain = {name: each for name, each in register.items() if name != "address"}
    kinds = {
        name: each.get("gen") if isinstance(each, dict) else each
        for name, each in plain.items()
    }
    assert kinds == {
        "activity": "Register",
        "resource": "register_pool",
        "order": "sequence",
        "token": "uuid",
        "email": "fake",
        "note": "fake",
        "channel": "web",
        "urgent": "boolean",
        "amount": "var",
        "quantity": "var",
        "price": "var",
        "total": "expr",
        "discount": "uniform",
        "comment": "literal",
        "due": "now",
        "made": "format_time",
        "items": "repeat",
    }
    assert register["order"] == {
        "gen": "sequence",
        "start": 1,
        "format": "ORD-{:06d}",
    }
    assert register["total"]["expr"] == "quantity * price"
    assert register["items"]["value"]["sku"]["kwargs"] == {"text": "SK-####"}


def test_shares_and_rates_are_within_three_standard_errors(blueprint, found):
    cases = found.order.cases
    register = blueprint["tasks"]["register"]["payload"]
    assert near(register["urgent"]["p"], 0.2, cases)
    assert near(register["discount"]["omit_rate"], 0.3, cases)
    assert near(register["comment"]["null_rate"], 0.4, cases)
    tier = blueprint["arrivals"]["cases"]["attributes"]["tier"]["options"]
    assert near(tier["gold"] / cases, 0.25, cases)
    lengths = register["items"]["times"]["options"]
    assert near(lengths[1] / cases, 0.5, cases) and near(
        lengths[3] / cases, 0.25, cases
    )


def test_a_simulated_payload_is_like_the_log(log, simulated):
    first = next(each for each in log.activities if each.name == "Register")
    second = next(each for each in simulated.activities if each.name == "Register")
    assert {k: type(v) for k, v in first.data.items() if k != "discount"} == {
        k: type(v) for k, v in second.data.items() if k != "discount"
    }
    due = [
        datetime.fromisoformat(each.data["due"]).timestamp() - each.end
        for each in simulated.activities
        if each.name == "Register"
    ]
    assert 86000 <= min(due) and max(due) <= 173000
    rows = [each.data for each in simulated.activities if each.name == "Register"]
    assert all(
        each["total"] == round(each["quantity"] * each["price"], 2) for each in rows
    )


# Fields that follow another


def test_the_dependencies_are_found_and_no_other(found):
    follows = {row.name: row.follows for row in found.payloads.rows if row.follows}
    assert follows == {"amount": "tier", "address.postcode": "address.city"}


def test_a_postcode_follows_its_city(log, simulated):
    allowed = {(a["city"], a["postcode"]) for a in values(log, "Register", "address")}
    made = [
        (a["city"], a["postcode"]) for a in values(simulated, "Register", "address")
    ]
    assert set(made) == allowed
    hull = [postcode for city, postcode in made if city == "Hull"]
    assert near(hull.count("HU2") / len(hull), 0.75, 200)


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


def test_independent_fields_give_no_dependency():
    wrong = 0
    for seed in range(20):
        rng = random.Random(seed)
        rows = [
            {
                **{f"c{n}": rng.choice("abcd") for n in range(5)},
                **{f"n{n}": round(rng.gauss(50, 9), 2) for n in range(5)},
            }
            for _ in range(500)
        ]
        links = find_links(columns_of(rows))
        wrong += bool(links.follows or links.formulas)
    assert wrong <= 1


def test_a_second_parent_is_named():
    rng = random.Random(1)
    rows = []
    for _ in range(4000):
        one, two = rng.choice("ab"), rng.choice("xy")
        share = 0.1 + 0.5 * (one == "a") + 0.3 * (two == "x")
        rows.append({"one": one, "two": two, "child": rng.random() < share})
    links = find_links([*columns_of(rows)])
    child = 2
    # The one that moves it most is the parent, whichever has fewer values
    assert links.follows[child].parent == 0 and links.second == {child: "two"}


def test_a_field_can_be_there_for_one_value_only():
    rng = random.Random(2)
    rows = []
    for _ in range(400):
        how = rng.choice(["card", "cash"])
        rows.append(
            {"how": how, **({"last": rng.randrange(99)} if how == "card" else {})}
        )
    rows[0] = {"how": "card", "last": 5}
    links = find_links(columns_of(rows))
    assert links.left_out_when == {1: (0, ("cash",))}


# Records of other activities


def test_a_reference_becomes_a_lookup(blueprint, simulated):
    ref = blueprint["tasks"]["inspect"]["payload"]["ref"]
    assert (ref["gen"], ref["task"], ref["path"]) == ("lookup", "register", "order")
    orders = set(values(simulated, "Register", "order"))
    assert len(values(simulated, "Inspect", "ref")) > 100
    assert set(values(simulated, "Inspect", "ref")) <= orders


def test_two_counters_are_no_reference():
    log = EventLog(
        tuple(
            Activity(str(n), name, n * 100.0 + place, data={column: n + place})
            for n in range(200)
            for place, (name, column) in enumerate([("a", "bill"), ("b", "parcel")])
        )
    )
    tasks = read_plain(discover(log, run=False).text)["tasks"]
    assert "lookup" not in repr(tasks)


# Values that change, and the routes that fields decide


def test_the_routes_read_the_fields_that_decide_them(blueprint):
    tasks = blueprint["tasks"]
    assert tasks["inspect"]["next"] == {
        "when": [{"condition": "attr.result == 'fail'", "task": "repair"}],
        "default": "choose",
    }
    (rule,) = tasks["choose"]["next"]["when"]
    limit = re.fullmatch(r"attr\.amount > ([\d.]+)", rule["condition"])
    assert rule["task"] == "approve" and abs(float(limit[1]) - 600) < 5
    assert tasks["inspect"]["set"] == {"result": {"gen": "var", "name": "result"}}


def test_a_state_changes_in_the_record_of_its_setter(simulated):
    for case in simulated.cases().values():
        repaired = False
        for each in sorted(case, key=lambda activity: activity.end):
            repaired = repaired or each.name == "Repair"
            if "state" in each.data:
                assert each.data["state"] == ("repaired" if repaired else "new")


def routed(rows):
    """Cases of `ab` or `ac`, each with the data of its first activity."""
    return EventLog(
        tuple(
            Activity(str(n), name, n * 100.0 + place, data=data if place == 0 else {})
            for n, (trace, data) in enumerate(rows)
            for place, name in enumerate(trace)
        )
    )


def test_a_null_that_is_drawn_does_not_decide():
    rows = [("ab", {"x": 1, "code": None}), ("ac", {"x": 1, "code": "k"})] * 50
    (task,) = [
        task
        for task in read_plain(discover(routed(rows), run=False).text)["tasks"].values()
        if isinstance(task.get("next"), dict)
    ]
    # Null is not a value that a condition can take from a field that is drawn
    assert "weights" in task["next"]


def test_a_limit_leaves_out_the_cases_without_the_number():
    rng = random.Random(9)
    log = []
    for number in range(400):
        first = None if number % 5 == 0 else rng.uniform(0, 100)
        kind = rng.choice("xy")
        trace = "ab" if kind == "x" and first is not None and first > 60 else "ac"
        data = {"size": first, "kind": kind}
        for place, name in enumerate(trace):
            log.append(Activity(str(number), name, number * 9.0 + place, data=data))
    text = discover(EventLog(tuple(log)), run=False).text
    assert "attr.size" in text
    for each in simulate(text, timezone.utc, 3).cases().values():
        size, kind = each[0].data["size"], each[0].data["kind"]
        if len(each) > 1:
            above = kind == "x" and size is not None and size > 61
            below = kind == "y" or size is None or size < 59
            assert not (above and each[1].name == "c") and not (
                below and each[1].name == "b"
            )


def test_a_random_route_gets_no_condition():
    rng = random.Random(4)
    rows = [(rng.choice(["ab", "ac"]), {"x": rng.random()}) for _ in range(500)]
    assert "when" not in discover(routed(rows), run=False).text


# What may be copied


def test_nothing_that_few_cases_share_is_written(log):
    rng = random.Random(6)
    staff = [f"{a} {b}" for a in ("Mia", "Joe", "Kim") for b in ("Moor", "Dale")]
    changed = []
    for number, each in enumerate(log.activities):
        data = dict(each.data)
        if each.name == "Register":
            data["supplier"] = "Zelda Quux" if number == 0 else "Acme"
            data["note"] = f"secret remark {number}"
            data["size"] = 987654.25 if number == 0 else round(rng.gauss(50, 9), 2)
            data["handler"] = {"name": rng.choice(staff)}
            data["pair"] = {"job": rng.choice(["nurse", "cook"]), "town": "Oslo"}
            if number < 8:
                data["pair"] = {"job": "pilot", "town": "Rome" if number else "Paris"}
        if each.name == "Ship":
            data["employee"] = rng.choice(staff)
        changed.append(replace(each, data=data))
    found = discover(replace(log, activities=tuple(changed)), run=False)
    for text in (found.text, report(found)):
        for secret in ("Zelda", "secret remark", "987654", "Paris", *staff):
            assert secret not in text
        assert "Acme" in text
    assert found.text.count("person_6") == 2


def test_the_check_stops_a_value_that_was_put_in_by_hand(log):
    secret = values(log, "Register", "note")[0]
    parts = {"register": {"payload": {"note": {"gen": "literal", "value": secret}}}}
    with pytest.raises(
        ValueError, match=r"register\.payload\.note would hold"
    ) as failed:
        check_copied(parts, log, log, 5)
    assert secret not in str(failed.value)
    names = values(log, "Register", "worker")
    with pytest.raises(ValueError, match="the name of a person"):
        check_copied({"a": names[0]}, log, EventLog(()), 5)


def test_the_guard_reads_every_field_beside_one_that_is_called_gen():
    rows = [("ab", {"gen": "word", "note": f"note {n}"}) for n in range(30)]
    log = routed(rows)
    parts = {"a": {"payload": {"gen": "word", "note": "note 7"}}}
    with pytest.raises(ValueError, match=r"a\.payload\.note would hold"):
        check_copied(parts, log, log, 5)
    check_copied({"a": {"payload": {"gen": "word"}}}, log, log, 5)


def test_a_text_with_marks_of_yaml_stays_the_same():
    odd = "${HOME}: 'a' {b} \"c\" # no"
    rows = [("ab", {"x": odd, "gen": "sample", "yes": "no"})] * 30
    found = discover(routed(rows), run=False)
    record = simulate(found.text, timezone.utc, 1).activities[0]
    assert record.data == {"x": odd, "gen": "sample", "yes": "no"}


# The types of a file


def test_csv_and_json_lines_give_the_same_fields(tmp_path):
    rng = random.Random(8)
    rows = []
    for number in range(300):
        row = {
            "case_id": f"c{number}",
            "activity": "Pay",
            "end_time": f"2026-03-0{1 + number // 100}T10:{number % 60:02}:00",
            "paid": rng.random() < 0.5,
            "amount": round(rng.gauss(50, 9), 2),
            "items": rng.randrange(1, 90),
            "zip": f"0{rng.randrange(1000, 9999)}",
        }
        if rng.random() < 0.8:
            row["gift"] = rng.choice("ab")
        rows.append(row)
    with (tmp_path / "log.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, [*rows[0], "gift"][: len({*rows[0], "gift"})])
        writer.writeheader()
        writer.writerows(rows)
    lines = "".join(json.dumps(row) + "\n" for row in rows)
    (tmp_path / "log.jsonl").write_text(lines)
    first, second = (
        discover(read_log(tmp_path / name), run=False).payloads.tasks["Pay"]
        for name in ("log.csv", "log.jsonl")
    )
    assert first == second
    assert first["payload"]["zip"]["kwargs"] == {"text": "0####"}
    assert first["payload"]["gift"]["omit_rate"] == pytest.approx(0.2, abs=0.08)


def test_only_json_lines_tell_null_from_absent(tmp_path):
    row = {"case_id": "1", "activity": "a", "end_time": "2026-03-01", "x": None}
    (tmp_path / "log.jsonl").write_text(json.dumps(row))
    (tmp_path / "log.csv").write_text("case_id,activity,end_time,x\n1,a,2026-03-01,\n")
    data = [
        dict(typed(read_log(tmp_path / name)).activities[0].data)
        for name in ("log.jsonl", "log.csv")
    ]
    assert data == [{"x": None}, {}]


# Numbers


@pytest.mark.parametrize(
    "draw",
    [
        lambda rng: rng.gamma(4, 25, 2000),
        lambda rng: rng.normal(-20, 5, 2000),
        lambda rng: np.concatenate([rng.normal(10, 1, 1000), rng.normal(90, 1, 1000)]),
    ],
    ids=["gamma", "below zero", "two peaks"],
)
def test_a_number_is_drawn_like_the_data(draw):
    data = np.round(draw(np.random.default_rng(3)), 2)
    units = [str(n) for n in range(len(data))]
    made = number_generator(list(data), units, 2, False)
    text = json.dumps(made)
    assert str(data.max()) not in text and str(data.min()) not in text
    rows = [("ab", {"x": float(each)}) for each in data]
    found = discover(routed(rows), run=False)
    drawn = np.asarray(values(simulate(found.text, timezone.utc, 2), "a", "x"))
    points = np.sort(np.concatenate([data, drawn]))
    shares = [
        np.searchsorted(np.sort(each), points, "right") / len(each)
        for each in (data, drawn)
    ]
    assert np.abs(shares[0] - shares[1]).max() < 0.08


def test_a_number_that_occurs_often_has_a_weight():
    rng = np.random.default_rng(5)
    data = [0.0] * 400 + [round(float(each), 2) for each in rng.normal(50, 5, 600)]
    made = number_generator(data, [str(n) for n in range(1000)], 2, False)
    assert made["gen"] == "weighted" and made["choices"][0] == {
        "value": 0.0,
        "weight": 400,
    }


def test_a_date_long_ago_is_not_the_time_of_the_record():
    records = Records([str(n) for n in range(50)])
    born = describe(("born",), [f"19{40 + n}-05-01" for n in range(50)], records)
    seen = describe(("seen",), [f"2026-05-{1 + n % 28:02}" for n in range(50)], records)
    assert born.kind is Kind.TIME and not born.detail["near"] and seen.detail["near"]


# Without payloads


def test_without_payloads_only_the_attributes_are_written(log):
    found = discover(log, run=False, payloads=False)
    assert found.payloads is None and "gen: fake" not in found.text
    tasks = read_plain(found.text)["tasks"]
    assert set(tasks["register"]["payload"]) == {"activity", "resource"}


def test_large_numbers_that_are_close_together_keep_their_digits():
    values = [1000001, 1000002] * 10
    units = [str(n) for n in range(20)]
    text = json.dumps(number_generator(values, units, 0, True))
    assert "100000" in text


def test_two_fields_never_share_the_name_of_a_var():
    paths = [("field_123_2",), ("123",)]
    names = _var_names(paths, {}, ())
    assert len(set(names.values())) == 2
    assert all(name.isidentifier() for name in names.values())


def test_a_whole_number_of_seconds_since_1970_is_a_time():
    begin = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
    log = EventLog(
        tuple(
            Activity(str(n), "a", begin + 5 * n, data={"timestamp": int(begin) + 5 * n})
            for n in range(40)
        )
    )
    payload = read_plain(discover(log, run=False).text)["tasks"]["a"]["payload"]
    assert payload["timestamp"]["gen"] != "sequence"
