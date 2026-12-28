"""The items of a case, which get a flow of their own in the blueprint."""

import random
from dataclasses import replace

import pytest
from mining_objects import WRITERS, as_objects, named_units, shop

from desflow.mining import read_log
from desflow.mining.compare import compare_logs
from desflow.mining.discover import discover
from desflow.mining.events import Activity, EventLog, Items
from desflow.mining.measure import measure
from desflow.mining.parts import (
    _case_of,
    group_names,
    of_cases,
    of_item,
    with_groups,
    with_items,
)
from desflow.mining.report import report
from desflow.mining.tune import tune

KINDS = {"Pick": "item", "Wrap": "item"}


@pytest.fixture(scope="module")
def orders():
    """Four days of the shop, with start times."""
    return with_items(named_units(shop(days=4)), KINDS)


@pytest.fixture(scope="module")
def found(orders):
    return discover(orders)


def built(cases, item, *, kinds, seed=1, more=None):
    """A log in which each order has 1 to 3 items. `item` gives the activities of one
    from its number and its start, and `more` those of the order beside its items."""
    draw = random.Random(seed)
    activities, owners = [], {}
    clock = 1_772_409_600.0
    for number in range(cases):
        clock += draw.expovariate(1 / 900)
        order = f"O{number}"
        activities.append(Activity(order, "Receive", end=clock + 60, start=clock))
        last = clock + 60
        for place in range(draw.randint(1, 3)):
            name = f"{order}-{place}"
            owners[name] = order
            own = item(draw, name, clock + 60)
            last = max(last, *(each.end for each in own))
            activities += own
        if more is not None:
            beside = more(draw, order, clock + 60)
            last = max(last, beside.end)
            activities.append(beside)
        activities.append(Activity(order, "Ship", end=last + 60, start=last))
    activities.sort(key=lambda each: each.began)
    log = EventLog(tuple(activities), shop_zone())
    return replace(log, items=Items(kinds, owners))


def shop_zone():
    from datetime import timezone

    return timezone.utc


def distances(comparison):
    return {each.title: each.distance for each in comparison.measures}


def test_the_flow_of_the_items_is_found_back(found):
    tasks = found.blueprint["tasks"]
    (part,) = found.parts
    assert part.kind == "item"
    assert set(part.layout.names) == {"Pick", "Wrap"}
    wait = tasks[found.layout.names[part.group]]["wait"]["all"]["item"]
    assert wait["each"] == "attr.item_count"
    assert wait["branch"]["task"] == "each_item"
    # A fragile item is wrapped, and the value is the item's own
    assert tasks["each_item"]["set_args"]["fragile"]["gen"] == "boolean"
    (rule,) = tasks["pick"]["next"]["when"]
    assert rule["condition"].startswith("arg.fragile")
    assert "attributes" not in tasks["pick"]
    assert tasks["ship"]["attributes"] == ["channel"]
    assert found.blueprint["resources"]["pick_pool"]["current_cap"] == 3
    assert found.blueprint["services"]["pick"]["dist"] == "gamma"


def test_a_run_is_as_close_as_the_log_to_itself(found):
    run = distances(found.comparison)
    # Minutes. The run has the days that the log has, and other random numbers
    assert run["cycle_time"] < 1.5
    assert run["cycle_time item"] < 1.0
    assert run["order item"] < 0.05
    assert run["field item.fragile"] < 0.05
    assert run["field channel"] < 0.05


def test_the_report_names_the_items(found):
    text = report(found)
    assert "stands for a flow of its own for each item of a case" in text
    assert "`arg.fragile" in text
    assert "| every item | fragile |" in text
    assert "how many item objects the cases have" in text


def test_the_formats_give_the_same_blueprint(tmp_path):
    objects = as_objects(named_units(shop(days=1)))
    texts = set()
    for name in ("log.json", "log.xml", "log.sqlite"):
        path = WRITERS[name](tmp_path / name, *objects)
        log = read_log(path, case_object="order")
        texts.add(discover(log, run=False).text)
    assert len(texts) == 1


def test_without_payloads_the_values_that_routes_need_are_kept(orders):
    found = discover(orders, payloads=False)
    tasks = found.blueprint["tasks"]
    assert set(tasks["each_item"]["set_args"]) == {"fragile"}
    assert tasks["pick"]["payload"]["fragile"] == {"gen": "expr", "expr": "arg.fragile"}
    assert distances(found.comparison)["order item"] < 0.05


def test_two_activities_of_an_item_at_once_keep_its_values():
    def item(draw, name, at):
        size = draw.choice(["big", "small"])
        data = {"size": size}
        cut = draw.uniform(100, 200)
        return [
            Activity(name, "Cut", end=at + cut, start=at, data=data),
            Activity(name, "Label", end=at + 150, start=at + 1, data=data),
            Activity(name, "Pack", end=at + 260, start=at + 200, data=data),
        ]

    kinds = dict.fromkeys(("Cut", "Label", "Pack"), "piece")
    found = discover(built(300, item, kinds=kinds))
    # A wait for both, inside the flow that the case waits for
    waits = [each for each in found.blueprint["tasks"].values() if "wait" in each]
    assert len(waits) == 2
    run = distances(found.comparison)
    assert run["order piece"] < 0.05
    assert run["field piece.size"] < 0.1


def test_a_value_that_one_of_two_activities_at_once_sets_is_read_after_both():
    def item(draw, name, at):
        grade = draw.choice(["good", "bad"])
        ends = at + draw.uniform(100, 200), at + draw.uniform(100, 200)
        found = [
            Activity(name, "Unpack", at, at - 20),
            Activity(name, "Grade", ends[0], at, data={"grade": grade}),
            Activity(name, "Weigh", ends[1], at),
        ]
        last = max(ends)
        after = "Repair" if grade == "bad" else "Store"
        return [*found, Activity(name, after, last + 60, last)]

    names = ("Unpack", "Grade", "Weigh", "Repair", "Store")
    log = built(400, item, kinds=dict.fromkeys(names, "part"))
    found = discover(log)
    tasks = found.blueprint["tasks"]
    conditions = [
        rule["condition"]
        for task in tasks.values()
        if isinstance(task.get("next"), dict)
        for rule in task["next"].get("when", ())
    ]
    assert any("arg.grade" in each for each in conditions)
    assert distances(found.comparison)["order part"] < 0.05


def test_what_a_case_does_beside_its_items_does_not_wait_for_them():
    def item(draw, name, at):
        return [Activity(name, "Pick", end=at + draw.uniform(300, 500), start=at)]

    def invoice(draw, order, at):
        return Activity(order, "Invoice", end=at + 90, start=at + 10)

    found = discover(built(300, item, kinds={"Pick": "item"}, more=invoice))
    (part,) = found.parts
    assert part.begin is None  # the items have no values
    assert f"par({part.group}, Invoice)" in str(found.order.tree) or (
        f"par(Invoice, {part.group})" in str(found.order.tree)
    )
    assert distances(found.comparison)["cycle_time"] < 1


def test_two_kinds_of_item_have_a_flow_each():
    def item(draw, name, at):
        if name.endswith("0"):
            return [Activity(name, "Print", end=at + 60, start=at)]
        return [Activity(name, "Pick", end=at + 120, start=at)]

    log = built(300, item, kinds={"Print": "paper", "Pick": "item"})
    found = discover(log)
    assert {part.kind for part in found.parts} == {"paper", "item"}
    by_kind = {part.kind: part.counts for part in found.parts}
    assert set(by_kind["paper"]) == {1}
    assert set(by_kind["item"]) == {1, 2}
    run = distances(found.comparison)
    assert run["order item"] == run["order paper"] == 0


def test_a_value_that_one_case_has_in_many_items_is_not_copied():
    def item(draw, name, at):
        label = "secret-word" if name.startswith("O7-") else draw.choice(["a", "b"])
        data = {"label": label}
        return [
            Activity(f"{name}{each}", "Pick", end=at + 100, start=at, data=data)
            for each in range(10)
        ]

    log = built(200, item, kinds={"Pick": "item"})
    owners = {each.case: each.case.split("-")[0] for each in log.activities}
    log = replace(log, items=Items(log.items.kinds, owners))
    found = discover(log)
    assert "secret-word" not in found.text
    assert "secret-word" not in report(found)


def test_the_name_of_an_item_can_be_that_of_an_activity():
    def item(draw, name, at):
        return [Activity(name, "Pick", end=at + 100, start=at)]

    found = discover(built(100, item, kinds={"Pick": "Ship"}))
    (part,) = found.parts
    assert part.group != "Ship"
    assert distances(found.comparison)["order"] < 0.02


def test_a_log_with_items_compared_with_itself_has_no_distance(orders):
    rows = distances(compare_logs(orders, orders))
    for title in ("order item", "cycle_time item", "field item.fragile"):
        assert rows[title] == 0, title
    # A measure that the log does not have is None
    assert all(value in (0, None) for value in rows.values())


def test_a_log_without_the_items_gives_a_reason(orders):
    alone = replace(of_cases(orders), items=Items({}, {}))
    rows = {each.title: each for each in compare_logs(orders, alone).measures}
    assert rows["order item"].distance is None
    assert rows["order item"].reason == "a log does not have them"


def test_tuning_keeps_the_items_of_a_case_together(orders):
    found = tune(orders, runs=5, score_runs=2, payloads=False)
    assert [part.kind for part in found.model.parts] == ["item"]
    assert any(each.measure == "cycle_time item" for each in found.scores)


def test_a_given_blueprint_refuses_a_log_with_items(orders, found):
    with pytest.raises(ValueError, match="parts with activities of their own"):
        measure(orders, found.blueprint)


@pytest.mark.parametrize(
    "key, case",
    [
        ("order-7-item-2", "order-7"),
        ("order-7/2", "order-7"),
        ("order-9-item-2", "order-9"),  # the case has no record of its own
    ],
)
def test_the_case_of_an_item_is_read_from_its_key(key, case):
    assert _case_of(key, {"order-7", "order-71"}) == case


@pytest.mark.parametrize(
    "written, read",
    [
        ("attr.size > 3", "arg.size > 3"),
        ("attr.name == 'attr.size'", "arg.name == 'attr.size'"),
        ("process.attr.size", "process.arg.size"),
        ("my_attr.size", "my_attr.size"),
    ],
)
def test_an_expression_reads_the_values_of_the_item(written, read):
    assert of_item(written) == read


def test_the_group_of_the_items_spans_all_their_work(orders):
    joint = of_cases(with_groups(orders, group_names(orders)))
    assert {each.name for each in joint.activities} == {"Receive", "item", "Ship"}
    case = next(group for group in joint.cases().values() if group[-1].name == "Ship")
    receive, items, ship = case
    assert receive.end <= items.began and items.end <= ship.began
