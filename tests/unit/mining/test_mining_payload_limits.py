"""What a discovered payload must never hold, and the logs whose model must still run."""

import json
import random
import uuid
import subprocess
import sys
from dataclasses import replace
from datetime import datetime, timezone
from itertools import takewhile
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pytest
import yaml

from desflow.builder.daily import due_steps
from desflow.builder.scenario import check_step
from desflow.mining import Activity, EventLog, compare_logs, read_log
from desflow.mining.blueprint import simulate
from desflow.mining.discover import discover
from desflow.mining.fields import personal_method, typed
from desflow.mining.generators import number_generator
from desflow.mining.links import find_links
from desflow.mining.payloads import check_copied
from desflow.mining.report import report
from mining_shop import shop_log
from test_mining_payloads import columns_of, values


def log_of(cases, gap=600.0, step=60.0):
    """A log from the activities of each case, as pairs of a name and its data."""
    return EventLog(
        tuple(
            Activity(f"c{n}", name, 1772409600 + n * gap + place * step, data=data)
            for n, case in enumerate(cases)
            for place, (name, data) in enumerate(case)
        )
    )


def one_field(name, found, rest=()):
    return log_of([[("a", {name: each}), ("b", {}), *rest] for each in found])


def shown(log, run=True):
    """All that a reader sees: the blueprint, the report and the comparison."""
    found = discover(log, run=run)
    measures = json.dumps(found.comparison.to_dict()) if found.comparison else ""
    return found.text + report(found) + measures


def ran(log, seed=3):
    return simulate(discover(log, run=False).text, timezone.utc, seed)


# Names in a mapping


def test_a_name_in_a_mapping_that_few_cases_have_is_counted_and_not_written():
    rare = ["Quux", "vint", "strand"]
    log = one_field(
        "votes",
        [{"base": n % 9, **({rare[n]: 7} if n < 3 else {})} for n in range(300)],
    )
    text = shown(log)
    assert not any(name in text for name in rare)
    assert "3 of its names are in too few cases" in text and "base" in text


@pytest.mark.parametrize(
    "mapping, secret",
    [
        (lambda n: {"Ann Lee" if n % 2 else "Bob Ray": 3}, "Ann Lee"),
        (lambda n: {"total": 3, f"user{n}": 1}, "user7"),
        (lambda n: {"total": 3, f"u{n % 3}@x.org": 1}, "u1@x.org"),
    ],
    ids=["people", "one for each case", "emails"],
)
def test_a_mapping_whose_names_are_data_is_not_written(mapping, secret):
    log = one_field("score", [mapping(n) for n in range(300)])
    assert secret not in shown(log)
    assert "score" not in repr(discover(log, run=False).payloads.tasks)


def test_the_check_reads_the_names_of_a_mapping():
    log = one_field(
        "votes", [{"base": 1, **({"Quux": 1} if n == 0 else {})} for n in range(9)]
    )
    for value in ({"Quux": 1}, {"gen": "object", "fields": {"Quux": 1}}):
        with pytest.raises(ValueError, match="would hold a value"):
            check_copied({"a": {"payload": {"votes": value}}}, log, log, 5)
    check_copied({"a": {"payload": {"votes": {"base": 1}}}}, log, log, 5)


# Values of few cases


def test_a_value_of_one_case_is_not_in_a_condition():
    rng = random.Random(0)
    cases = []
    for number in range(600):
        case = [("open", {})]
        for _ in range(25 if number == 3 else rng.choice([1, 1, 2])):
            who = "Quux" if number == 3 else rng.choice("abd")
            after = {"a": "mid", "Quux": "left", "b": rng.choice(["left", "right"])}
            case += [("look", {"who": who}), (after.get(who, "right"), {})]
        cases.append([*case, ("close", {})])
    text = shown(log_of(cases), run=False)
    assert "attr.who == 'a'" in text and "Quux" not in text


def test_the_check_reads_the_conditions():
    log = one_field("who", ["Quux", *["ok"] * 9])
    parts = {"the routes": {"conditions": {"0": "Quux"}}}
    with pytest.raises(ValueError, match="the routes"):
        check_copied(parts, log, log, 5)


@pytest.mark.parametrize(
    "draw, extreme",
    [
        (lambda rng: rng.randrange(18, 80), 103),
        (lambda rng: rng.randrange(20, 90) * 1000, 950000),
        (lambda rng: round(rng.gauss(500, 90), 2), 98000.0),
        (lambda rng: rng.randrange(-500, 500), -73000),
        (lambda rng: rng.randrange(1, 4), 64),
    ],
)
@pytest.mark.parametrize("size", [15, 400])
def test_a_round_extreme_of_one_case_is_no_bound(draw, extreme, size):
    rng = random.Random(1)
    data = [extreme, *(draw(rng) for _ in range(size - 1))]
    decimals = 2 if isinstance(extreme, float) else 0
    made = number_generator(data, [str(n) for n in range(size)], decimals, not decimals)
    found = []

    def walk(value):
        if isinstance(value, dict):
            value = [each for name, each in value.items() if name != "counts"]
        if isinstance(value, list):
            for each in value:
                walk(each)
        else:
            found.append(value)

    walk(made)
    assert extreme not in found


@pytest.mark.parametrize("listed", [False, True], ids=["field", "in a list"])
def test_the_text_of_an_identifier_needs_five_cases(listed):
    refs = [f"Quux {n}" for n in range(1, 8)]
    if listed:
        log = one_field("docs", [refs, *[[]] * 300])
    else:
        first = [("a", {}), *(("b", {"ref": ref}) for ref in refs)]
        log = log_of([first, *[[("a", {}), ("b", {})]] * 300], step=5)
    assert "Quux" not in shown(log, run=False)


@pytest.mark.parametrize(
    "value",
    [
        {"gen": "sequence", "start": 1, "format": "Quux {}"},
        {"gen": "sequence", "start": 1, "format": "Quux {:01d}"},
        {"gen": "fake", "method": "bothify", "kwargs": {"text": "Quux #"}},
    ],
)
def test_the_check_reads_the_text_of_an_identifier(value):
    log = one_field("ref", [f"Quux {n}" for n in range(3)])
    with pytest.raises(ValueError, match="would hold a value"):
        check_copied({"a": {"payload": {"ref": value}}}, log, log, 5)
    many = one_field("ref", [f"Quux {n}" for n in range(9)])
    check_copied({"a": {"payload": {"ref": value}}}, many, many, 5)


# People


@pytest.mark.parametrize(
    "path, found, method",
    [
        (["nurses", "[]"], ["Mia Moor", "Joe Dale"], "name"),
        (["approvers"], ["Mia Moor", "Joe Dale"], "name"),
        (["clerk"], ["Mia Moor", "Joe Dale"], "name"),
        (["assigned"], ["Mia Moor", "Joe Dale"], "name"),
        (["team"], ["Mia Moor", "Joe Dale"], "name"),
        (["name"], ["Mia Moor", "Joe Dale"], "name"),
        (["employee"], ["Moor, Mia", "Dale, Joe"], "name"),
        (["customer"], ["Mia", "Joe"], "name"),
        (["customer_first"], ["Greta", "Hugo"], "first_name"),
        (["handler", "name"], ["Mia Moor", "Joe Dale"], "name"),
        (["phone"], ["+44 20 7946 0958", "020-7946-0999"], "phone_number"),
        (["mobile"], [447911123456, 447911123457], "phone_number"),
        (["home_address"], ["1 High St", "2 Low Rd"], "street_address"),
        (["ip"], ["10.0.0.1", "192.168.1.9"], "ipv4"),
        # Names of other things
        (["customer_city"], ["Leeds", "York"], None),
        (["customer_type"], ["Gold", "Basic"], None),
        (["passenger"], ["Yes", "No"], None),
        (["phone"], ["apple", "pixel"], None),
        (["product_name"], ["Red Shoe", "Blue Hat"], None),
        (["team"], ["north", "south"], None),
    ],
)
def test_what_is_personal(path, found, method):
    assert personal_method(tuple(path), found * 5) == method


def test_a_number_with_a_plus_stays_a_text(tmp_path):
    rows = "".join(
        f"{n},a,2026-03-01T10:{n % 60:02},+4479111{n:05d},+4820{n * 7919 % 100000:05d}\n"
        for n in range(300)
    )
    (tmp_path / "log.csv").write_text("case_id,activity,end_time,phone,line\n" + rows)
    log = read_log(tmp_path / "log.csv")
    assert typed(log).activities[0].data["line"] == "+482000000"
    payload = discover(log, run=False).payloads.tasks["a"]["payload"]
    assert payload["phone"] == {"gen": "fake", "method": "phone_number"}


# Models that must run


@pytest.mark.parametrize("size", [20, 60, 400])
def test_whole_numbers_from_0_give_a_blueprint_that_runs(size):
    draws = [
        lambda rng: int(rng.geometric(0.25)) - 1,
        lambda rng: int(rng.geometric(0.4)) - 1,
        lambda rng: int(rng.poisson(1)),
        lambda rng: 0 if rng.random() < 0.5 else int(rng.integers(1, 60)),
    ]
    for seed in range(6):
        rng = np.random.default_rng(seed)
        data = [
            {
                **{f"n{k}": draw(rng) for k, draw in enumerate(draws)},
                "l": [1] * draws[0](rng),
            }
            for _ in range(size)
        ]
        log = log_of([[("a", each), ("b", {})] for each in data])
        found = values(ran(log), "a", "n0")
        assert all(isinstance(each, int) and each >= 0 for each in found)
        if size == 400:
            zeros = [
                each.count(0) / len(each) for each in ([r["n0"] for r in data], found)
            ]
            assert abs(zeros[0] - zeros[1]) < 0.1


def test_a_null_never_reaches_a_limit():
    rng = random.Random(0)
    cases = []
    for number in range(1000):
        size = None if number % 25 == 0 else round(rng.uniform(0, 100), 2)
        side = size is None or rng.random() < 0.04
        after = ["side"] if side else ["mid", "big" if size > 50 else "small"]
        cases.append([(name, {"size": size}) for name in ["a", *after]])
    log = log_of(cases)
    assert "attr.size is not None and" in discover(log, run=False).text
    assert len(ran(log).cases()) > 900


def sticky(leave):
    rng = random.Random(0)
    cases = []
    for _ in range(600):
        case, state = [("open", {"st": "new"})], rng.choice("wdddd")
        while True:
            case += [("poll", {"st": state}), ("rest", {"st": state})]
            if state == "d" or rng.random() < leave:
                break
            case.append(("hold", {}))
        cases.append([*case, ("close", {"st": state})])
    return log_of(cases, gap=9000, step=10)


def test_a_loop_whose_value_cannot_change_still_ends(tmp_path):
    log = sticky(0.04)
    path = tmp_path / "loop.yaml"
    path.write_text(discover(log, run=False).text)
    # In a program of its own, because a run without an end could not be stopped here
    code = (
        "import sys; from datetime import timezone; from pathlib import Path; "
        "from desflow.mining.blueprint import simulate; "
        "print(len(simulate(Path(sys.argv[1]).read_text(), timezone.utc, 3).cases()))"
    )
    done = subprocess.run(
        [sys.executable, "-c", code, str(path)],
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    assert int(done.stdout) > 100


# What a rule is learned from


def test_the_rounds_of_a_case_are_no_new_evidence():
    for seed in range(6):
        rng = random.Random(seed)
        cases = []
        for _ in range(24):
            size, way = round(rng.uniform(0, 100), 2), rng.choice(["left", "right"])
            case = [("open", {"size": size})]
            for _ in range(20):
                case += [("look", {}), (way, {})]
            cases.append([*case, ("close", {})])
        assert "attr.size" not in discover(log_of(cases), run=False).text


def test_an_attribute_that_was_never_set_can_decide():
    rng = random.Random(4)
    cases = []
    for _ in range(500):
        audited = rng.random() < 0.5
        audit = [("audit", {"grade": rng.choice(["hi", "lo"])})] if audited else []
        cases.append([("open", {}), *audit, ("mid", {}), ("x" if audited else "y", {})])
    log = log_of(cases)
    assert "attr.grade is not None, task: x" in discover(log, run=False).text
    for case in ran(log).cases().values():
        names = [each.name for each in case]
        assert "x" not in names or "audit" in names


# Null, and fields that are not there


def rates(log, activity, column):
    rows = [each.data for each in log.activities if each.name == activity]
    gone = sum(column not in row for row in rows)
    null = sum(column in row and row[column] is None for row in rows)
    return gone / len(rows), null / len(rows)


def test_computed_copied_and_looked_up_fields_keep_their_nulls():
    rng = random.Random(1)
    cases = []
    for n in range(600):
        q, p = rng.randrange(1, 40), round(rng.uniform(1, 9), 2)
        data = {
            "q": q,
            "p": p,
            "total": round(q * p, 2),
            "sum": round(q + p, 2),
            "q2": q,
        }
        data |= {k: None for k in ("total", "sum", "q2") if rng.random() < 0.3}
        known = n >= 6 and rng.random() < 0.7
        prev = f"O-{rng.randrange(max(0, n - 5), n):05d}" if known else None
        cases.append([("a", {**data, "id": f"O-{n:05d}"}), ("b", {"prev": prev})])
    log = log_of(cases)
    found = discover(log, run=False)
    a, b = (found.payloads.tasks[name] for name in "ab")
    assert "q * p" in repr(a) and "q + p" in repr(a) and "lookup" in repr(b)
    run = simulate(found.text, timezone.utc, 3)
    for place in (("a", "total"), ("a", "sum"), ("a", "q2"), ("b", "prev")):
        assert rates(run, *place)[1] == pytest.approx(rates(log, *place)[1], abs=0.08)
    assert "the histogram of prev" in report(found)


def test_a_record_can_lack_the_value_of_its_case():
    rng = random.Random(1)
    cases = []
    for _ in range(600):
        data = {"tier": rng.choice(["gold", "basic"])}
        cases.append(
            [("a", data), ("b", data), ("c", data if rng.random() < 0.5 else {})]
        )
    log = log_of(cases)
    run = ran(log)
    assert rates(run, "c", "tier")[0] == pytest.approx(0.5, abs=0.08)
    assert rates(run, "b", "tier") == (0, 0)
    task = discover(log, run=False).payloads.tasks["c"]
    # The case keeps its value for the routes after this record
    assert not task.get("set") and "omit_rate" in task["payload"]["tier"]


def test_null_and_absent_stay_apart_in_a_value_of_the_case():
    rng = random.Random(1)
    cases = []
    for _ in range(600):
        tier = rng.choice(["gold", "basic", None, 0])
        data = {} if tier == 0 else {"tier": tier}
        cases.append([("a", data), ("b", data)])
    for name in "ab":
        gone, null = rates(ran(log_of(cases)), name, "tier")
        assert gone == pytest.approx(0.25, abs=0.08)
        assert null == pytest.approx(0.25, abs=0.08)


def test_a_category_can_decide_whether_a_mapping_is_there():
    rng = random.Random(1)
    rows = []
    for _ in range(400):
        how = rng.choice(["card", "cash"])
        card = {"last": rng.randrange(1000, 9999), "net": rng.choice(["v", "m"])}
        rows.append({"how": how, **({"card": card} if how == "card" else {})})
    log = log_of([[("a", row), ("b", {})] for row in rows])
    found = discover(log, run=False)
    assert "omit_when: how == 'cash'" in found.text
    for each in simulate(found.text, timezone.utc, 3).activities:
        if each.name == "a":
            assert ("card" in each.data) == (each.data["how"] == "card")


# Fields that follow others


def test_a_reference_is_found_when_two_activities_have_the_identifier():
    rng = random.Random(1)
    cases = []
    for n in range(500):
        data = {"order": f"O-{n:05d}"}
        prev = {"prev": f"O-{rng.randrange(max(0, n - 5), n):05d}"} if n else {}
        cases.append([("make", data), ("pay", data), ("ret", prev)])
    log = log_of(cases)
    ref = discover(log, run=False).payloads.tasks["ret"]["payload"]["prev"]
    assert (ref["gen"], ref["task"], ref["path"]) == ("lookup", "make", "order")
    run = ran(log)
    assert len(values(run, "ret", "prev")) > 300
    assert set(values(run, "ret", "prev")) <= set(values(run, "make", "order"))


def test_a_reference_to_an_earlier_record_of_the_case_is_told():
    rng = random.Random(1)
    cases = []
    for _ in range(200):
        one, two = (str(uuid.UUID(int=rng.getrandbits(128))) for _ in range(2))
        cases.append(
            [("issue", {"no": one}), ("issue", {"no": two}), ("ref", {"of": one})]
        )
    note = "takes its of from the last issue of its case"
    assert any(note in each for each in discover(log_of(cases), run=False).notes)
    cases = [[a, b, ("ref", {"of": b[1]["no"]})] for a, b, _ in cases]
    assert not any(note in each for each in discover(log_of(cases), run=False).notes)


def test_a_list_whose_items_cannot_be_written_is_left_out():
    """The length of the list follows the kind, and each mapping has names of its own."""
    rows = []
    for number in range(200):
        kind = "one" if number % 2 else "two"
        size = 1 if kind == "one" else 2
        items = [{f"k{number}-{place}": 1} for place in range(size)]
        rows.append({"kind": kind, "items": items})
    found = discover(log_of([[("a", row), ("b", {})] for row in rows]), run=False)
    assert "object object" not in found.text
    assert "items" not in found.payloads.tasks["a"]["payload"]


def test_a_formula_is_found_among_many_numbers():
    rng = random.Random(1)
    rows = []
    for _ in range(300):
        row = {f"n{k}": round(rng.gauss(50, 9), 3) for k in range(30)}
        rows.append({**row, "total": round(row["n17"] * row["n29"], 2)})
    links = find_links(columns_of(rows))
    assert links.formulas[30].sign == "*" and links.formulas[30].parts == (17, 29)


def test_a_switch_holds_at_most_100_values():
    rng = random.Random(1)
    rows = []
    for _ in range(6000):
        parent = rng.randrange(12)
        rows.append(
            {"p": f"p{parent}", "c": f"c{parent}-{rng.choice('abcdefghijklmno')}"}
        )
    log = log_of([[("a", row), ("b", {})] for row in rows])
    made = discover(log, run=False).payloads.tasks["a"]["payload"]["c"]
    held = [len(each["options"]) for each in made["cases"].values()]
    assert sum(held) <= 100 and len(held) == 6 and "default" in made


def test_the_case_of_the_log_is_the_key_of_the_entity():
    log = log_of([[("a", {"order": f"c{n}"}), ("b", {})] for n in range(50)])
    task = discover(log, run=False).payloads.tasks["a"]
    assert task["payload"]["order"] == {"gen": "entity"}


def test_a_number_of_seconds_keeps_its_fraction():
    log = log_of([[("a", {}), ("b", {})] for _ in range(100)], gap=600.3)
    changed = [replace(each, data={"at": each.end + 0.25}) for each in log.activities]
    found = ran(replace(log, activities=tuple(changed)))
    at = [each.data["at"] - each.end for each in found.activities]
    assert all(isinstance(each.data["at"], float) for each in found.activities)
    assert max(map(abs, at)) < 2
    # Each is not a whole second, as a rounded number would be
    assert sum(each.data["at"] % 1 != 0 for each in found.activities) > 150


# The report


def test_the_report_lists_each_kind_of_copy():
    rng = random.Random(1)
    rows = [
        {
            "rate": 1234.5,
            "word": "empirical",
            "ref": f"INV-{n:05d}",
            "code": f"K{rng.randrange(1000, 9999)}",
            "size": rng.choice([rng.gauss(10, 1), rng.gauss(90, 1)]),
            "nurse": rng.choice(["Mia Moor", "Joe Dale"]),
        }
        for n in range(300)
    ]
    text = report(
        discover(log_of([[("a", row), ("b", {})] for row in rows]), run=False)
    )
    lines = {line for line in text.splitlines() if line.startswith("- the ")}
    copied = next(line for line in lines if "the values of" in line)
    fixed = next(line for line in lines if "fixed part" in line)
    shapes = next(line for line in lines if "the histogram of size" in line)
    people = next(line for line in lines if "the people in" in line)
    assert "rate" in copied and "word" in copied and "nurse" not in copied
    assert "ref" in fixed and "code" in fixed
    assert "word" not in shapes and "nurse" in people


def test_the_members_of_a_pool_are_counted_when_payloads_are_written():
    log = shop_log()
    member = sorted({each.resource for each in log.activities if each.resource})[0]
    whole = discover(log, run=False)
    assert member not in report(whole)
    assert member in report(discover(log, run=False, payloads=False))


def test_an_error_of_the_run_names_no_file_of_ours():
    text = """
services: {s: {dist: constant, value: 1}}
arrivals: {a: {dist: constant, value: 1, spawn: t, attributes: {x: null}}}
tasks:
  t: {service: s, attributes: [x], next: {when: [{condition: attr.x > 1, task: u}], default: u}}
  u: {payload: null}
run: {until: 10 s}
"""
    with pytest.raises(ValueError) as failed:
        simulate(text, timezone.utc, 1)
    assert "blueprint.yaml" not in str(failed.value)


# The same as before


@pytest.mark.parametrize("version, payloads", [("1_9_0", False), ("1_10_0", True)])
def test_the_blueprint_is_that_of_an_earlier_release(version, payloads):
    path = Path(__file__).parent / f"shop_{version}.txt"
    found = discover(shop_log(), run=False, payloads=payloads)
    # The hours were steps from the start of the run then, and are daily steps now
    now, then = (
        found.text.split("scenario:\n"),
        path.read_text("utf-8").split("scenario:\n"),
    )
    assert now[0] == then[0]
    new, old = (yaml.safe_load("scenario:\n" + each[1]) for each in (now, then))
    assert (new["run"], old["run"]) == (
        {"until": "672 hours", "drain": True},
        {"until": "840 hours", "drain": True},
    )
    simulation = found.blueprint["simulation"]
    start = datetime.fromisoformat(simulation["logical_start_time"])
    zone = (
        ZoneInfo(simulation["timezone"]) if "timezone" in simulation else timezone.utc
    )
    steps = [check_step(step) for step in new["scenario"]]
    due = due_steps(steps, 0.0, start.replace(tzinfo=zone), zone)
    listed = [
        {"at": f"{at / 3600:g} hours", **step}
        for at, _, step in takewhile(lambda each: each[0] < 840 * 3600, due)
    ]
    for step in listed:
        step.pop("daily")
        step.pop("days", None)
    assert [each for each in listed if "path" in each] == [
        each for each in old["scenario"] if "path" in each
    ]
    # The run now ends at 672 hours, where a step only stopped the arrivals before
    before = [each for each in listed if float(each["at"].split()[0]) < 672]
    assert before == [
        each for each in old["scenario"] if float(each["at"].split()[0]) < 672
    ]


# The comparison


def compared(first, second):
    return {
        each.title.removeprefix("field "): each
        for each in compare_logs(first, second).measures
        if each.field is not None
    }


def test_a_value_that_changes_in_one_log_only_is_seen_from_both_sides():
    steady = log_of([[("a", {"t": "x"}), ("b", {"t": "x"})]] * 100)
    changing = log_of([[("a", {"t": "x"}), ("b", {"t": "y"})]] * 100)
    for pair in ((steady, changing), (changing, steady)):
        found = compared(*pair)
        assert found["a.t"].distance == 0 and found["b.t"].distance == 1


def test_the_fields_of_an_activity_in_one_log_only_are_named():
    first = log_of([[("a", {"t": "x"})]] * 50)
    second = log_of([[("a", {"t": "x"}), ("c", {"only": 1})]] * 50)
    assert compared(first, second)["c.only"].reason == "only the second log has it"
    assert compared(second, first)["c.only"].reason == "only the first log has it"


def test_the_names_that_are_data_are_not_compared():
    log = one_field("by", [{"Ann Lee" if n % 2 else "Bob Ray": 1} for n in range(100)])
    assert "Ann Lee" not in json.dumps(compare_logs(log, log).to_dict())


ENVELOPE = ["value", "key", "task", "instance", "timestamp", "sim_ts", "stream_type"]


@pytest.mark.parametrize("name", ENVELOPE)
def test_a_field_can_have_the_name_of_a_part_of_the_record(name):
    log = one_field(name, ["u", "v"] * 100)
    run = ran(log)
    assert set(values(run, "a", name)) == {"u", "v"}
    assert compared(log, run)[f"a.{name}"].distance < 0.2
