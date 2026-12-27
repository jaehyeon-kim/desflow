"""A shop whose orders have several items, and its log in the three forms of OCEL 2.0."""

import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timezone
from xml.sax.saxutils import quoteattr

from desflow.mining.blueprint import simulate, to_yaml

# An object: its kind, its values as (name, time, value), and the objects it names
# An event: its kind, its time, its values, and the objects it names
EPOCH = "1970-01-01T00:00:00Z"

SMALL_OBJECTS = {
    "O1": ("order", [("channel", EPOCH, "web")], ["I1", "I2"]),
    "O2": ("order", [("channel", EPOCH, "shop")], ["I3"]),
    "I1": ("item", [("weight", EPOCH, "5")], ["B1"]),
    "I2": ("item", [("weight", EPOCH, "7")], []),
    "I3": (
        "item",
        [("weight", EPOCH, "2"), ("weight", "2026-03-02T09:30:00Z", "3")],
        [],
    ),
    "B1": ("box", [], []),
    "V1": ("van", [], ["O1", "O2"]),
    "Ann": ("worker", [], []),
    "P1": ("price list", [], []),
}
SMALL_EVENTS = {
    "e0": ("Fuel", "2026-03-02T08:00:00Z", {}, ["V1"]),
    "e1": ("Receive", "2026-03-02T09:00:00Z", {"desk": "A"}, ["O1", "I1", "I2"]),
    "e2": ("Receive", "2026-03-02T09:10:00Z", {"desk": "B"}, ["O2", "I3"]),
    "e3": ("Pick", "2026-03-02T09:20:00Z", {}, ["I1", "Ann"]),
    "e4": ("Pick", "2026-03-02T09:40:00Z", {}, ["I2", "I3", "Ann"]),
    "e5": ("Fold", "2026-03-02T09:45:00Z", {}, ["B1"]),
    "e6": ("Print", "2026-03-02T09:50:00Z", {}, ["P1"]),
    "e7": ("Drive", "2026-03-02T10:00:00Z", {}, ["V1", "Ann"]),
}


def write_json(path, objects, events):
    def types(values):
        names = {}
        for kind, attributes in values:
            names.setdefault(kind, set()).update(attributes)
        return [
            {
                "name": kind,
                "attributes": [{"name": n, "type": "string"} for n in sorted(found)],
            }
            for kind, found in names.items()
        ]

    def related(names):
        found = [{"objectId": name, "qualifier": "of"} for name in names]
        return {"relationships": found} if found else {}

    content = {
        "objectTypes": types((k, [v[0] for v in vs]) for k, vs, _ in objects.values()),
        "eventTypes": types((k, list(vs)) for k, _, vs, _ in events.values()),
        "objects": [
            {
                "id": name,
                "type": kind,
                "attributes": [
                    {"name": key, "time": time, "value": value}
                    for key, time, value in values
                ],
                **related(others),
            }
            for name, (kind, values, others) in objects.items()
        ],
        "events": [
            {
                "id": name,
                "type": kind,
                "time": time,
                "attributes": [{"name": k, "value": v} for k, v in values.items()],
                **related(others),
            }
            for name, (kind, time, values, others) in events.items()
        ],
    }
    path.write_text(json.dumps(content), encoding="utf-8")
    return path


def write_xml(path, objects, events, relation="relationship"):
    def related(names):
        inside = "".join(
            f'<{relation} object-id={quoteattr(name)} qualifier="of"/>'
            for name in names
        )
        return f"<objects>{inside}</objects>" if inside else ""

    lines = ["<log><object-types/><event-types/><objects>"]
    for name, (kind, values, others) in objects.items():
        attributes = "".join(
            f"<attribute name={quoteattr(key)} time={quoteattr(time)}>{value}</attribute>"
            for key, time, value in values
        )
        lines.append(
            f"<object id={quoteattr(name)} type={quoteattr(kind)}>"
            f"<attributes>{attributes}</attributes>{related(others)}</object>"
        )
    lines.append("</objects><events>")
    for name, (kind, time, values, others) in events.items():
        attributes = "".join(
            f"<attribute name={quoteattr(key)}>{value}</attribute>"
            for key, value in values.items()
        )
        lines.append(
            f"<event id={quoteattr(name)} type={quoteattr(kind)} time={quoteattr(time)}>"
            f"<attributes>{attributes}</attributes>{related(others)}</event>"
        )
    lines.append("</events></log>")
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def write_sqlite(path, objects, events):
    def tables(part, rows, more=()):
        """The two general tables of a part, and one for each of its types."""
        kinds = dict.fromkeys(kind for _, kind, _ in rows)
        names = {kind: kind.title().replace(" ", "") for kind in kinds}
        run(f"CREATE TABLE {part}_map_type (ocel_type TEXT, ocel_type_map TEXT)")
        run(f"CREATE TABLE {part} (ocel_id TEXT PRIMARY KEY, ocel_type TEXT)")
        database.executemany(
            f"INSERT INTO {part}_map_type VALUES (?, ?)", names.items()
        )
        database.executemany(
            f"INSERT OR IGNORE INTO {part} VALUES (?, ?)",
            [(name, kind) for name, kind, _ in rows],
        )
        for kind, table in names.items():
            own = [(name, row) for name, of, row in rows if of == kind]
            columns = list(
                dict.fromkeys(["ocel_time", *more, *(k for _, r in own for k in r)])
            )
            quoted = ", ".join(f'"{each}"' for each in ("ocel_id", *columns))
            run(f'CREATE TABLE "{part}_{table}" ({quoted})')
            marks = ", ".join("?" * (len(columns) + 1))
            database.executemany(
                f'INSERT INTO "{part}_{table}" VALUES ({marks})',
                [(name, *(row.get(each) for each in columns)) for name, row in own],
            )

    def pairs(table, columns, rows):
        run(f"CREATE TABLE {table} ({columns}, ocel_qualifier)")
        database.executemany(f"INSERT INTO {table} VALUES (?, ?, 'of')", rows)

    with closing(sqlite3.connect(path)) as database:
        run = database.execute
        rows = []
        for name, (kind, values, _) in objects.items():
            start = {key: value for key, time, value in values if time == EPOCH}
            rows.append((name, kind, {"ocel_time": EPOCH, **start}))
            rows += [
                (name, kind, {"ocel_time": t, "ocel_changed_field": key, key: value})
                for key, t, value in values
                if t != EPOCH
            ]
        tables("object", rows, ("ocel_changed_field",))
        tables(
            "event",
            [
                (name, kind, {"ocel_time": time, **values})
                for name, (kind, time, values, _) in events.items()
            ],
        )
        pairs(
            "event_object",
            "ocel_event_id, ocel_object_id",
            [(name, other) for name, each in events.items() for other in each[3]],
        )
        pairs(
            "object_object",
            "ocel_source_id, ocel_target_id",
            [(name, other) for name, each in objects.items() for other in each[2]],
        )
        database.commit()
    return path


WRITERS = {
    "log.jsonocel": write_json,
    "log.json": write_json,
    "log.xmlocel": write_xml,
    "log.xml": write_xml,
    "log.sqlite": write_sqlite,
    "log.sqlite3": write_sqlite,
}


def shop(days=3, seed=5, pickers=3):
    """The log of a shop: an order is received, its items are picked and the fragile ones
    wrapped, each on its own, and the order is shipped when all are done."""
    key = {"gen": "expr", "expr": "process.key + '/' + str(arg.n)"}
    fragile = {"gen": "expr", "expr": "arg.fragile"}
    blueprint = {
        "simulation": {
            "sim_id": "Shop",
            "factor": 0,
            "logical_start_time": "2026-03-02T00:00:00",
        },
        "resources": {
            "clerks": {"current_cap": 1},
            "pickers": {"current_cap": pickers},
            "wrappers": {"current_cap": 1},
        },
        "services": {
            "receive": {"dist": "gamma", "shape": 9, "scale": 10},
            "pick": {"dist": "gamma", "shape": 9, "scale": 20},
            "wrap": {"dist": "gamma", "shape": 9, "scale": 15},
            "ship": {"dist": "gamma", "shape": 9, "scale": 10},
        },
        "arrivals": {
            "orders": {
                "dist": "exponential",
                "mean": 300,
                "spawn": "receive",
                "attributes": {
                    "size": {"gen": "integer", "bounds": [1, 5]},
                    "channel": {"gen": "weighted", "options": {"web": 3, "shop": 1}},
                },
            }
        },
        "tasks": {
            "receive": {
                "resource": "clerks",
                "service": "receive",
                "attributes": ["channel"],
                "payload": {"activity": "Receive", "resource": "clerks"},
                "next": "items",
            },
            "items": {
                "wait": {
                    "all": {
                        "items": {
                            "each": "attr.size",
                            "branch": {
                                "task": "pick",
                                "args": {
                                    "n": {"gen": "expr", "expr": "each.index + 1"},
                                    "fragile": {"gen": "boolean", "p": 0.4},
                                },
                            },
                        }
                    }
                },
                "payload": None,
                "next": "ship",
            },
            "pick": {
                "key": key,
                "resource": "pickers",
                "service": "pick",
                "payload": {
                    "activity": "Pick",
                    "resource": "pickers",
                    "fragile": fragile,
                },
                "next": {
                    "when": [{"condition": "arg.fragile", "task": "wrap"}],
                    "default": "done",
                },
            },
            "wrap": {
                "key": key,
                "resource": "wrappers",
                "service": "wrap",
                "payload": {
                    "activity": "Wrap",
                    "resource": "wrappers",
                    "fragile": fragile,
                },
            },
            "done": {"payload": None},
            "ship": {
                "resource": "clerks",
                "service": "ship",
                "attributes": ["channel"],
                "payload": {"activity": "Ship", "resource": "clerks"},
            },
        },
        "run": {"until": f"{days} days"},
    }
    return simulate(to_yaml(blueprint), timezone.utc, seed)


def named_units(log):
    """The log with a name for each unit of a resource: the first that is free."""
    free, activities = {}, []
    for each in log.activities:
        units = free.setdefault(each.resource, [])
        for number, until in enumerate(units):
            if until <= each.start:
                break
        else:
            number = len(units)
            units.append(0)
        units[number] = each.end
        activities.append(replace(each, resource=f"{each.resource} {number + 1}"))
    return replace(log, activities=tuple(activities))


def as_objects(log):
    """The objects and the events of the shop's log."""
    objects, events = {}, {}
    for case, group in log.cases().items():
        order, _, item = case.partition("/")
        data = group[0].data
        if item:
            values = [("fragile", EPOCH, str(data["fragile"]).lower())]
            objects[case] = ("item", values, [])
        else:
            objects[case] = ("order", [("channel", EPOCH, data["channel"])], [])
    for case in objects:
        order, _, item = case.partition("/")
        if item and order in objects:
            objects[order][2].append(case)
    for number, each in enumerate(sorted(log.activities, key=lambda each: each.end)):
        if each.case.partition("/")[0] not in objects:
            continue
        time = datetime.fromtimestamp(each.end, timezone.utc).isoformat()
        events[f"e{number}"] = (
            each.name,
            time,
            {"resource": each.resource},
            [each.case],
        )
    return objects, events
