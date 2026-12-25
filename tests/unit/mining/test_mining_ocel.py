"""OCEL 2.0 logs, in which an event can belong to several kinds of object."""

import json
import random
import sqlite3
from datetime import datetime, timezone

import pytest
import yaml

from desflow.mining import Columns, read_log
from desflow.mining.discover import discover
from mining_objects import (
    SMALL_EVENTS,
    SMALL_OBJECTS,
    WRITERS,
    write_json,
    write_xml,
)

BY_WORKER = Columns(resource="worker")


def small(tmp_path, name="log.json", columns=BY_WORKER, **changes):
    objects = {**SMALL_OBJECTS, **changes.get("objects", {})}
    events = {**SMALL_EVENTS, **changes.get("events", {})}
    path = WRITERS[name](tmp_path / name, objects, events)
    return read_log(path, columns, case_object="order")


@pytest.mark.parametrize("name", WRITERS)
def test_every_format_gives_the_same_log(tmp_path, name):
    log = small(tmp_path, name)
    found = {
        case: [(each.name, each.resource) for each in group]
        for case, group in log.cases().items()
    }
    assert found == {
        "O1": [("Receive", None), ("Drive", "Ann")],
        "O2": [("Receive", None), ("Drive", "Ann")],
        "I1": [("Pick", "Ann")],
        "I2": [("Pick", "Ann")],
        "I3": [("Pick", "Ann")],
    }
    assert log.items.kinds == {"Pick": "item"}
    assert log.items.cases == {"I1": "O1", "I2": "O1", "I3": "O2"}
    assert log.cases()["O1"][0].data == {"channel": "web", "desk": "A"}
    # The value that the item had at its first event
    assert log.cases()["I3"][0].data == {"weight": "3"}


def test_what_has_no_link_to_a_case_is_counted(tmp_path):
    log = small(tmp_path)
    # A van's fuel came before any of its orders. A box is a part of an item, and one
    # level is followed
    assert log.left_out == {
        "before a case with a link to their objects": 1,
        "of box, without a link to an object of order": 1,
        "of price list, without a link to an object of order": 1,
    }


def test_the_other_name_of_the_relation_in_xml_is_read(tmp_path):
    first = write_xml(tmp_path / "a.xml", SMALL_OBJECTS, SMALL_EVENTS)
    second = write_xml(tmp_path / "b.xml", SMALL_OBJECTS, SMALL_EVENTS, "relobj")
    both = [read_log(path, case_object="order") for path in (first, second)]
    assert both[0] == both[1]


def test_the_resource_is_an_attribute_or_a_kind_of_object(tmp_path):
    log = small(tmp_path, columns=Columns(resource="desk"))
    received = [each.resource for each in log.activities if each.name == "Receive"]
    assert received == ["A", "B"]
    assert all("desk" not in each.data for each in log.activities)
    with pytest.raises(ValueError, match="no kind of object called 'boss'"):
        small(tmp_path, columns=Columns(resource="boss"))


def test_an_event_that_cases_and_items_have_is_two_activities(tmp_path):
    more = {"e8": ("Pick", "2026-03-02T09:55:00Z", {}, ["O1"])}
    log = small(tmp_path, events=more)
    assert log.items.kinds == {"Pick (item)": "item"}
    assert [each.name for each in log.cases()["O1"]] == ["Receive", "Pick", "Drive"]


def test_an_object_that_each_case_has_once_is_not_a_part(tmp_path):
    more = {
        "N1": ("invoice", [], ["O1"]),
        "N2": ("invoice", [], ["O2"]),
    }
    sent = {
        "e8": ("Send invoice", "2026-03-02T11:00:00Z", {}, ["N1"]),
        "e9": ("Send invoice", "2026-03-02T11:10:00Z", {}, ["N2"]),
    }
    log = small(tmp_path, objects=more, events=sent)
    assert [each.name for each in log.cases()["O1"]][-1] == "Send invoice"
    assert set(log.items.kinds.values()) == {"item"}


def test_an_object_of_one_case_can_come_before_it(tmp_path):
    quotes = {f"Q{n}": ("quote", [], [f"O{n}"]) for n in (1, 2)}
    written = {
        f"q{n}": ("Quote", f"2026-03-02T08:3{n}:00Z", {}, [f"Q{n}"]) for n in (1, 2)
    }
    log = small(tmp_path, objects=quotes, events=written)
    assert [each.name for each in log.cases()["O1"]] == ["Quote", "Receive", "Drive"]


def test_an_event_of_two_kinds_of_part_is_counted_once(tmp_path):
    boxes = {f"C{n}": ("carton", [], ["O1"]) for n in (1, 2)}
    more = {
        "e8": ("Pack", "2026-03-02T09:52:00Z", {}, ["I1", "C1"]),
        "e9": ("Pack", "2026-03-02T09:53:00Z", {}, ["I2", "C2"]),
        "e10": ("Seal", "2026-03-02T09:54:00Z", {}, ["C1"]),
    }
    log = small(tmp_path, objects=boxes, events=more)
    # A carton has two types of event with Seal, and an item has two with Pick
    packed = [each.case for each in log.activities if each.name == "Pack"]
    assert packed in (["C1", "C2"], ["I1", "I2"])
    assert not any("Pack (" in each.name for each in log.activities)


def shared(tmp_path, kind, events):
    """The log of orders that share the objects A and B of a kind."""
    names = {name for *_, each in events for name in each}
    objects = {
        name: (kind if name in "AB" else "order", [], []) for name in sorted(names)
    }
    rows = {
        f"e{n}": (name, f"2026-03-{day:02d}T{hour:02d}:00:00Z", {}, list(of))
        for n, (name, day, hour, of) in enumerate(events)
    }
    path = write_json(tmp_path / "log.json", objects, rows)
    return read_log(path, case_object="order")


def test_the_orders_of_one_trip_do_not_get_the_events_of_the_next(tmp_path):
    events = []
    for day, orders in enumerate((("1", "2"), ("3", "4"), ("5", "6")), start=2):
        events += [("Load", day, 8 + n, ("A", each)) for n, each in enumerate(orders)]
        events += [("Drive", day, 10, ("A",)), ("Unload", day, 12, ("A",))]
    log = shared(tmp_path, "van", events)
    assert {tuple(each.name for each in case) for case in log.cases().values()} == {
        ("Load", "Drive", "Unload")
    }
    (note,) = log.notes
    assert note.startswith("6 events name no case") and "makes 12 activities" in note


def test_an_order_paid_after_its_trip_does_not_get_the_next_trips(tmp_path):
    events = []
    for day in range(1, 11):
        events += [("Load", day, 8, ("A", f"{day}")), ("Drive", day, 10, ("A",))]
        events.append(("Pay", day + 3, 18, (f"{day}",)))
    cases = shared(tmp_path, "van", events).cases()
    assert all([e.name for e in c] == ["Load", "Drive", "Pay"] for c in cases.values())


def test_orders_that_wait_for_their_trip_at_the_end_change_nothing(tmp_path):
    events = []
    for day in range(1, 11):
        events.append(("Load", day, 8, ("A", f"{day}")))
        if day < 10:
            events.append(("Drive", day, 10, ("A",)))
    # Two more of three orders that the van of the last day has not taken away
    events += [("Load", 10, 9, ("A", "11")), ("Load", 10, 10, ("A", "12"))]
    log = shared(tmp_path, "van", events)
    assert sum(each.name == "Drive" for each in log.activities) == 9


def test_an_invoice_of_two_orders_is_of_both(tmp_path):
    orders = {f"O{n}": ("order", [], []) for n in range(3, 45)}
    bills = {f"B{n}": ("bill", [], []) for n in range(3, 44)}
    events = {
        f"b{n}": ("Bill", "2026-03-03T09:00:00Z", {}, [f"O{n}", f"B{min(n, 43)}"])
        for n in range(3, 45)
    } | {
        f"c{n}": ("Clear", "2026-03-04T09:00:00Z", {}, [f"B{n}"]) for n in range(3, 44)
    }
    log = small(tmp_path, objects=orders | bills, events=events)
    cleared = {each.case for each in log.activities if each.name == "Clear"}
    assert cleared == set(orders)


def test_a_call_of_a_customer_belongs_to_the_orders_that_are_open(tmp_path):
    events = []
    for number in range(20):
        events += [
            ("Place", number + 1, 8, ("AB"[number % 2], str(number))),
            ("Ship", number + 1, 12, (str(number),)),
        ]
    # One call while an order of A is open, and one of B between two orders
    events += [("Call", 3, 10, ("A",)), ("Call", 3, 10, ("B",))]
    log = shared(tmp_path, "customer", events)
    called = [each.case for each in log.activities if each.name == "Call"]
    assert called == ["2"]
    assert log.left_out == {"after the cases with a link to their objects": 1}


def test_a_type_in_the_file_decides_the_value(tmp_path):
    path = write_json(tmp_path / "log.json", SMALL_OBJECTS, SMALL_EVENTS)
    content = json.loads(path.read_text())
    for kind in content["objectTypes"]:
        for each in kind["attributes"]:
            each["type"] = {"weight": "integer"}.get(each["name"], "string")
    path.write_text(json.dumps(content))
    log = read_log(path, case_object="order")
    assert log.cases()["I1"][0].data == {"weight": 5}


@pytest.mark.parametrize("given", [None, "crate"])
def test_the_kind_of_a_case_must_be_named(tmp_path, given):
    path = write_json(tmp_path / "log.json", SMALL_OBJECTS, SMALL_EVENTS)
    kinds = r"box \(1\), item \(3\), order \(2\), price list \(1\), van \(1\)"
    with pytest.raises(ValueError, match=kinds):
        read_log(path, case_object=given)


def test_another_kind_of_log_takes_no_object(tmp_path):
    path = tmp_path / "log.csv"
    path.write_text("case_id,activity,end_time\n1,Pick,2026-03-02T09:00:00\n")
    with pytest.raises(ValueError, match="has one kind of case"):
        read_log(path, case_object="order")


@pytest.mark.parametrize(
    ("name", "text", "message"),
    [
        ("a.json", "{", "cannot be read as JSON"),
        ("a.json", "[]", "not an OCEL 2.0 log"),
        ("a.json", '{"ocel:events": {}}', "an OCEL 1.0 log"),
        ("a.json", '{"events": [{}], "objects": []}', "not an OCEL 2.0 log"),
        ("a.json", '{"events": [], "objects": []}', "has no events"),
        ("a.xml", "<log", "cannot be read as XML"),
        ("a.xml", "<page/>", "not an OCEL 2.0 log"),
        ("a.sqlite", "text that is no database", "cannot be read as an OCEL 2.0 log"),
    ],
)
def test_a_file_that_is_no_object_log_is_refused(tmp_path, name, text, message):
    path = tmp_path / name
    path.write_text(text)
    with pytest.raises(ValueError, match=message):
        read_log(path, case_object="order")


def test_a_wrong_time_or_object_names_its_event(tmp_path):
    with pytest.raises(ValueError, match="event e8: 'noon' is not an ISO 8601 time"):
        small(tmp_path, events={"e8": ("Pick", "noon", {}, ["I1"])})
    with pytest.raises(ValueError, match="event e8 names the object 'X'"):
        small(tmp_path, events={"e8": ("Pick", "2026-03-02T09:55:00Z", {}, ["X"])})


def test_a_database_is_only_read(tmp_path):
    path = tmp_path / "log.sqlite"
    sqlite3.connect(path).close()
    before = path.read_bytes()
    with pytest.raises(ValueError, match="no such table"):
        read_log(path, case_object="order")
    assert path.read_bytes() == before


@pytest.mark.parametrize("resource", [None, "van"])
def test_a_van_that_nobody_named_as_the_resource_is_in_a_note(tmp_path, resource):
    orders = {f"{n}": ("order", [], []) for n in range(8)}
    events = {
        f"e{n}": (
            "Deliver",
            f"2026-03-0{n + 1}T09:00:00Z",
            {},
            ["V", f"{n}", f"{n + 4}"],
        )
        for n in range(4)
    }
    objects = {"V": ("van", [], []), **orders}
    path = write_json(tmp_path / "log.json", objects, events)
    log = read_log(path, Columns(resource=resource), case_object="order")
    noted = [note for note in log.notes if "--resource van" in note]
    assert len(noted) == (resource is None)


def test_items_and_shared_deliveries_of_a_known_process_are_found_again(tmp_path):
    rng = random.Random(5)
    objects, events, ready, free, now = {}, [], [], [0.0, 0.0], 0.0
    for n in range(600):
        now += rng.expovariate(1 / 600)
        items = [f"o{n}-{i}" for i in range(rng.randint(1, 3))]
        objects[f"o{n}"] = ("order", [], items)
        received = now + rng.gammavariate(4, 15)
        events.append((received, "Receive", "clerk", [f"o{n}"]))
        picked = []
        for item in items:
            objects[item] = ("item", [], [])
            picker = free.index(min(free))
            free[picker] = max(received, free[picker]) + rng.gammavariate(4, 30)
            picked.append(free[picker])
            events.append((free[picker], "Pick", f"picker {picker}", [item]))
        ready.append((max(picked), f"o{n}"))
    ready.sort()
    back = 0.0
    for at in range(0, 600, 4):
        orders = ready[at : at + 4]
        back = max(orders[-1][0], back) + rng.gammavariate(9, 100)
        objects[f"d{at}"] = ("delivery", [], [])
        names = [f"d{at}", *(name for _, name in orders)]
        events.append((back, "Deliver", "van", names))
    start = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
    written = {
        f"e{number}": (
            name,
            datetime.fromtimestamp(start + time, timezone.utc).isoformat(),
            {"resource": who},
            names,
        )
        for number, (time, name, who, names) in enumerate(sorted(events, key=str))
    }
    path = write_json(tmp_path / "log.json", objects, written)
    model = yaml.safe_load(
        discover(read_log(path, case_object="order"), run=False).text
    )
    assert model["tasks"]["deliver"]["batch"] == {"size": 4, "started": "service"}
    assert model["resources"][model["tasks"]["deliver"]["resource"]]["current_cap"] == 1
    assert "each" in str(model["tasks"]["item"]["wait"])
    service = model["services"]["deliver"]
    mean = service.get("mean") or service["shape"] * service["scale"]
    assert abs(mean - 900) < 3 * 300 / 150**0.5
