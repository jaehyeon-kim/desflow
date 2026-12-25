"""OCEL 2.0 logs, in which an event can belong to several kinds of object."""

import json
import sqlite3

import pytest

from desflow.mining import Columns, read_log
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
        "without a link to an object of order": 2,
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
    with pytest.raises(ValueError, match="It has box, item, order, price list, van"):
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
