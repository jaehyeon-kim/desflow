"""A split that would give wrong records is refused before any run starts, at its line."""

import pytest

from desflow import LowLevelModel, SimulationContext, Split
from desflow.blueprint.loader import BlueprintError
from desflow.builder.context import parts_of
from desflow.builder.split_checks import SplitRefused
from desflow.cli.check import check_file
from desflow.values import Template

# The parts of a model that a split takes as it is. Each case replaces some of them
MODEL = {
    "simulation": "{sim_id: Shop, factor: 0, random_seed: 7}",
    "run": "{until: 1 day, split: {runs: 4, window: 1 hour}}",
    "arrivals": "{orders: {dist: exponential, rate: 0.2, spawn: order}}",
    "tasks": "{order: {payload: {a: 1}}}",
}


def problem_of(tmp_path, **changed):
    """What `desflow check` says about the model with these sections, without its path."""
    path = tmp_path / "shop.yaml"
    (tmp_path / "names.csv").write_text("name\na\n")
    sections = {**MODEL, **changed}
    path.write_text("\n".join(f"{k}: {v}" for k, v in sections.items() if v))
    problem = check_file(path).problem
    return problem and problem.removeprefix(str(path))


def split(**lists):
    """A run section with these lists in the split."""
    given = ", ".join(f"{key}: [{names}]" for key, names in lists.items())
    return f"{{until: 1 day, split: {{runs: 4, window: 1 hour, {given}}}}}"


STATUS = "{status: {a: new}, stock: 5}"
CHANGES = "{order: {payload: {a: 1}, on: [{path: Shop.variables.stock, value: 4}]}}"  # a change
COUNTS = (
    "run.split: tasks.order counts the instances of tasks.order, and sees those of its "
    "own run only. Name tasks.order in own, or run the model as one"
)
QUEUE = {
    "resources": "{packers: {current_cap: 1, max_cap: 2}}",
    "tasks": "{order: {payload: {a: 1}, resource: packers, service_time: 5}}",
}

REFUSED = {
    "a spawn that counts the instances of a task": (
        {
            "tasks": "{order: {payload: {a: 1}, spawn: {task: pack, "
            "count: running(pack)}}, pack: {payload: {b: 1}}}",
        },
        "run.split: tasks.order counts the instances of tasks.pack, and sees those of "
        "its own run only. Name tasks.pack in own, or run the model as one",
    ),
    "an action whose spawn counts the instances of a task": (
        {
            "tasks": "{order: {payload: {a: 1}, on: [{spawn: {task: pack, "
            "count: running(pack)}}]}, pack: {payload: {b: 1}}}",
        },
        "run.split: tasks.order counts the instances of tasks.pack, and sees those of "
        "its own run only. Name tasks.pack in own, or run the model as one",
    ),
    "no window": (
        {"run": "{until: 1 day, split: {runs: 4}}"},
        "run.split needs window: how much simulated time passes before a run sees the "
        "changes of the others, such as 1 hour",
    ),
    "no until": (
        {"run": "{split: {runs: 4, window: 1 hour}}"},
        "run.split needs run.until, so that all runs end at the same time",
    ),
    "a queue without a rule": (
        QUEUE,
        "run.split: all runs use resources.packers. Name it in own to give each run its "
        "own, or run the model as one",
    ),
    "a queue in share": (
        {**QUEUE, "run": split(share="resources.packers")},
        "run.split.share: resources.packers is a queue. Runs in step cannot share one, "
        "only name it in own",
    ),
    "a variable without a rule": (
        {"variables": STATUS, "tasks": CHANGES},
        "run.split: tasks.order changes variables.stock, which other runs read. Name it "
        "in share, add or own",
    ),
    "rows without a rule": (
        {
            "tasks": "{order: {payload: {a: {gen: lookup, task: seen, path: b}}}, "
            "seen: {payload: {b: 1}}}",
            "arrivals": "{orders: {dist: exponential, rate: 0.2, spawn: order}, "
            "views: {dist: exponential, rate: 0.2, spawn: seen}}",
        },
        "run.split: each run would read its own rows of tasks.seen only. Name it in share "
        "or own",
    ),
    "add on text": (
        {"variables": STATUS, "run": split(add="variables.status")},
        "run.split.add: variables.status is not a number, so its changes cannot be added "
        "up",
    ),
    "two lists": (
        {
            "variables": STATUS,
            "run": split(share="variables.stock", add="variables.stock"),
        },
        "run.split: variables.stock is in share and in add",
    ),
    "a list and a pattern": (
        {
            "variables": STATUS,
            "run": split(share="variables.stock", own="variables.*"),
        },
        "run.split: variables.stock is in share and in own",
    ),
    "an unknown name": (
        {"variables": STATUS, "run": split(share="variables.stok")},
        "run.split.share: no task or variable 'stok'; did you mean 'variables.stock'?",
    ),
    "an unknown name in own": (
        {"run": split(own="queues.*")},
        "run.split.own: no part 'queues.*'",
    ),
    "a paced run": (
        {"simulation": "{sim_id: Shop, factor: 1}"},
        "run.split runs as fast as it can, so it needs factor: 0 and no go_live_at",
    ),
    "a run that goes live": (
        {
            "simulation": "{sim_id: Shop, factor: 0, logical_start_time: -7d, "
            "go_live_at: now}"
        },
        "run.split runs as fast as it can, so it needs factor: 0 and no go_live_at",
    ),
    "decisions of an agent": (
        {
            "decisions": "{reviewer: {type: kafka, bootstrap_servers: 'localhost:9', "
            "request_topic: asked, answer_topic: answered}}"
        },
        "run.split cannot be repeated with decision 'reviewer', whose answers arrive by "
        "the wall clock. A Python function can decide",
    ),
    "work that is open at the start": (
        {"start_state": "{entities: [{key: order-1, task: order}]}"},
        "run.split does not take start_state: each run would start with all of its "
        "entities",
    ),
    "ingress": (
        {
            "variables": STATUS,
            "ingress": "[{type: File, config: {path: changes.jsonl}}]",
        },
        "run.split cannot be repeated with ingress, which arrives by the wall clock",
    ),
    "stop": (
        {
            "variables": STATUS,
            "run": '{until: 1 day, stop: {condition: "t > 5"}, '
            "split: {runs: 4, window: 1 hour}}",
        },
        "run.split does not take run.stop: one run would end while the others go on",
    ),
    "segments": (
        {
            "run": "{until: 1 day, segments: {every: 1 hour}, "
            "split: {runs: 4, window: 1 hour}}"
        },
        "run.split does not take run.segments: the runs already stop at the end of each "
        "window",
    ),
    "steps": (
        {"run": "{until: 1 day, steps: true, split: {runs: 4, window: 1 hour}}"},
        "run.split does not take run.steps: the runs already stop at the end of each "
        "window",
    ),
    "unique": (
        {
            "tasks": "{order: {payload: {a: {gen: integer, bounds: [1, 9], unique: true}}}}"
        },
        "run.split: unique in tasks.order holds within one run only. Use a sequence, or "
        "name tasks.order in own",
    ),
    "a table made again": (
        {
            "egress": "[{type: Postgres, config: {table_name: orders, table_policy: drop_and_create, "
            "connection_dsn: 'postgresql://localhost/none'}}]"
        },
        "run.split: each run would drop table orders and the records of the others. "
        "Create it in run.before",
    ),
    "rows that end the run": (
        {"tasks": "{order: {payload: {a: {gen: row, file: names.csv, on_end: stop}}}}"},
        "run.split: a row with on_end: stop in tasks.order would end one run while the "
        "others go on. Use on_end: loop, or name tasks.order in own",
    ),
    "a batch": (
        {"tasks": "{order: {payload: {a: 1}, batch: {size: 2}}}"},
        "run.split: a batch of tasks.order holds the entities of one run only. Name "
        "tasks.order in own, or run the model as one",
    ),
    "a task that interrupts others": (
        {
            "tasks": "{order: {payload: {a: 1}, interrupt: {task: pack}}, "
            "pack: {payload: {a: 1}, service_time: 5}}"
        },
        "run.split: tasks.order interrupts tasks.pack, and sees those of its own run "
        "only. Name tasks.pack in own, or run the model as one",
    ),
    "previous over a divided stream": (
        {"tasks": "{order: {payload: {a: {gen: previous, path: a, default: 1}}}}"},
        "run.split: previous in tasks.order reads the last record of its own run only. "
        "Name tasks.order in own, or give its arrival count or keys",
    ),
    "a number of entities that is drawn": (
        {
            "arrivals": "{orders: {gap: 5, max_events: {gen: integer, bounds: [1, 9]}, "
            "spawn: order}}"
        },
        "run.split: each run would draw another max_events for arrivals.orders. Write a "
        "number or an expression, or name arrivals.orders in own, which starts all of it "
        "in each run",
    ),
    "a task that switches an arrival": (
        {"tasks": "{order: {payload: {a: 1}, deactivate: orders}}"},
        "run.split: tasks.order switches arrivals.orders in its own run only. Name "
        "arrivals.orders in own, which starts all of it in each run, or run the model as "
        "one",
    ),
    "a count of running tasks": (
        {"tasks": '{order: {payload: {a: {gen: expr, expr: "len(running(order))"}}}}'},
        COUNTS,
    ),
    "a count of running tasks in vars": (
        {
            "tasks": '{order: {vars: {n: {gen: expr, expr: "running(order)"}}, '
            "payload: {a: {gen: var, name: n}}}}"
        },
        COUNTS,
    ),
    "a count of running tasks in vars_once": (
        {
            "tasks": '{order: {vars_once: {n: {gen: expr, expr: "running(order)"}}, '
            "payload: {a: {gen: var, name: n}}}}"
        },
        COUNTS,
    ),
    "an action that switches an arrival": (
        {"tasks": "{order: {payload: {a: 1}, on: [{deactivate: orders}]}}"},
        "run.split: tasks.order switches arrivals.orders in its own run only. Name "
        "arrivals.orders in own, which starts all of it in each run, or run the model as "
        "one",
    ),
    "a signal that interrupts a task": (
        {
            "signals": "{closed: {once: false, on: [{interrupt: {task: order}}]}}",
            "tasks": "{order: {payload: {a: 1}, service_time: 5}}",
            "run": split(own="signals.closed"),
        },
        "run.split: signals.closed interrupts tasks.order, and sees those of its own run "
        "only. Name tasks.order in own, or run the model as one",
    ),
    "a wait for whole flows": (
        {
            "tasks": "{order: {payload: {a: 1}, "
            "wait: {running: {task: pack, whole_flow: true}}}, "
            "pack: {payload: {a: 1}, service_time: 5}}",
            "arrivals": "{orders: {dist: exponential, rate: 0.2, spawn: order}, "
            "packs: {dist: exponential, rate: 0.2, spawn: pack}}",
        },
        "run.split: tasks.order waits for the flows of tasks.pack, and sees those of its "
        "own run only. Name tasks.pack in own, or run the model as one",
    ),
    "previous in a task that another subscribes to": (
        {
            "tasks": "{order: {payload: {a: 1}, subscribe: {task: pack}}, "
            "pack: {payload: {a: {gen: previous, path: a, default: 1}}}}",
        },
        "run.split: previous in tasks.pack reads the last record of its own run only. "
        "Name tasks.pack in own, or give its arrival count or keys",
    ),
    "a step that computes the pace from shared rows": (
        {
            "tasks": "{order: {payload: {a: 1}}}",
            "run": split(share="tasks.order"),
            "scenario": "[{at: 90, path: Shop.arrival.orders.rate, "
            "value: {gen: lookup, task: order, path: a, latest_by: a}}]",
        },
        "run.split: a scenario step of arrivals.orders reads tasks.order, which differs "
        "between the runs until the end of a window. Give a value that every run knows, "
        "or run the model as one",
    ),
    "a gap that reads a shared variable": (
        {
            "variables": STATUS,
            "tasks": CHANGES,
            "run": split(add="variables.stock"),
            "arrivals": "{orders: {gap: {gen: param, path: Shop.variables.stock}, "
            "spawn: order}}",
        },
        "run.split: the gap of arrivals.orders reads variables.stock, which differs "
        "between the runs until the end of a window. Give a value that every run knows, "
        "or run the model as one",
    ),
    "an incident that computes the pace from a shared variable": (
        {
            "variables": STATUS,
            "tasks": CHANGES,
            "run": split(add="variables.stock"),
            "incidents": "{rush: {targets: [Shop.arrival.orders.rate], "
            "every: {dist: constant, value: 50}, lasts: {dist: constant, value: 5}, "
            "value: {gen: param, path: Shop.variables.stock}}}",
        },
        "run.split: an incident of arrivals.orders reads variables.stock, which differs "
        "between the runs until the end of a window. Give a value that every run knows, "
        "or run the model as one",
    ),
    "a pace from a variable that a step computes": (
        {
            "variables": "{stock: 5, k: 1}",
            "tasks": CHANGES,
            "run": split(add="variables.stock"),
            "scenario": "[{at: 90, path: Shop.variables.k, "
            "value: {gen: param, path: Shop.variables.stock}}, "
            "{at: 91, path: Shop.arrival.orders.rate, "
            "value: {gen: param, path: Shop.variables.k}}]",
        },
        "run.split: a scenario step of arrivals.orders reads variables.k, which differs "
        "between the runs until the end of a window. Give a value that every run knows, "
        "or run the model as one",
    ),
    "a gap that reads a level": (
        {
            "containers": "{tank: {current_cap: 9, max_cap: 9}}",
            "run": split(own="containers.tank"),
            "arrivals": "{orders: {gap: 1 + level.tank, spawn: order}}",
        },
        "run.split: the gap of arrivals.orders reads containers.tank, which each run has "
        "for itself. Give a value that every run knows, or run the model as one",
    ),
    "a gap that reads a queue": (
        {
            **QUEUE,
            "run": split(own="resources.packers"),
            "arrivals": "{orders: {gap: 1 + queue.packers, spawn: order}}",
        },
        "run.split: the gap of arrivals.orders reads resources.packers, which each run "
        "has for itself. Give a value that every run knows, or run the model as one",
    ),
    **{
        f"a gap that reads {read} of a {title}": (
            {
                kind: f"{{part: {{{settings}}}}}",
                "run": split(own=f"{kind}.part"),
                "arrivals": f"{{orders: {{gap: 1 + {value}, spawn: order}}}}",
            },
            f"run.split: the gap of arrivals.orders reads {kind}.part, which each run "
            f"has for itself. Give a value that every run knows, or run the model as one",
        )
        for title, kind, settings, reads in (
            (
                "resource",
                "resources",
                "current_cap: 1, max_cap: 2",
                {"held": "len(held(part))", "waiting": "len(waiting(part))"},
            ),
            (
                "store",
                "stores",
                "current_cap: 5, max_cap: 5",
                {
                    "level": "level.part",
                    "putting": "len(putting(part))",
                    "getting": "len(getting(part))",
                },
            ),
        )
        for read, value in reads.items()
    },
    "a gap that reads a variable in own": (
        {
            "variables": STATUS,
            "run": split(own="variables.stock"),
            "arrivals": "{orders: {gap: {gen: param, path: Shop.variables.stock}, "
            "spawn: order}}",
        },
        "run.split: the gap of arrivals.orders reads variables.stock, which each run has "
        "for itself. Take it out of own when only the scenario changes it, or run the "
        "model as one",
    ),
    "a step that computes the pace from the rows of a task": (
        {
            "run": split(share="tasks.order"),
            "scenario": "[{at: 90, path: Shop.arrival.orders.rate, "
            "value: {gen: aggregate, task: order, path: a, last: 5, function: mean}}]",
        },
        "run.split: a scenario step of arrivals.orders reads tasks.order, which differs "
        "between the runs until the end of a window. Give a value that every run knows, "
        "or run the model as one",
    ),
    "a pace that an incident in own changes": (
        {
            "run": split(own="incidents.rush"),
            "incidents": "{rush: {targets: [Shop.arrival.orders.rate], value: 4, "
            "every: {dist: constant, value: 50}, lasts: {dist: constant, value: 5}}}",
        },
        "run.split: incidents.rush changes the pace of arrivals.orders, and comes at "
        "other times in each run. Name arrivals.orders in own too, or give "
        "incidents.rush times that every run knows",
    ),
    "a pace from an arrival in own that a task changes": (
        {
            "run": split(own="arrivals.other"),
            "arrivals": "{orders: {dist: exponential, rate: 0.2, spawn: order}, "
            "other: {dist: constant, value: 7, spawn: order}}",
            "tasks": "{order: {payload: {a: 1}, "
            "on: [{path: Shop.arrival.other.value, value: 4}]}}",
            "scenario": "[{at: 90, path: Shop.arrival.orders.rate, "
            "value: {gen: param, path: Shop.arrival.other.value}}]",
        },
        "run.split: a scenario step of arrivals.orders reads arrivals.other, which "
        "each run has for itself. Give a value that every run knows, or run the model "
        "as one",
    ),
    "an incident on a shared variable": (
        {
            "variables": STATUS,
            "run": split(share="variables.stock"),
            "incidents": "{fire: {targets: [Shop.variables.stock], value: 0, "
            "every: {dist: constant, value: 50}, lasts: {dist: constant, value: 5}}}",
        },
        "run.split.share: incident 'fire' sets variables.stock and puts it back, which "
        "the changes of other runs would undo. Name it in own",
    ),
}


@pytest.mark.parametrize("changed, message", REFUSED.values(), ids=REFUSED)
def test_a_split_is_refused_at_its_line(tmp_path, changed, message):
    problem = problem_of(tmp_path, **changed)
    assert problem is not None
    place, _, text = problem.removeprefix(":").partition(": ")
    assert text.endswith(message), problem
    assert place.isdigit()


ACCEPTED = {
    "nothing shared": {},
    "one run needs no window": {"run": "{split: {runs: 1}}"},
    "a queue in own": {**QUEUE, "run": split(own="resources.packers")},
    "a queue in own by pattern": {**QUEUE, "run": split(own="resources.*")},
    "a variable in add": {
        "variables": STATUS,
        "tasks": CHANGES,
        "run": split(add="variables.stock"),
    },
    "a step that computes the pace from what every run knows": {
        "variables": STATUS,
        "scenario": "[{at: 90, path: Shop.arrival.orders.rate, value: {gen: expr, "
        "expr: \"registry['Shop.arrival.orders.rate'] * registry['Shop.variables.stock']\"}}]",
    },
    "decisions of a function": {
        "decisions": "{reviewer: {type: python, function: !python math.floor}}",
    },
    "previous of an entity": {
        "tasks": "{order: {payload: {a: {gen: previous, path: a, default: 1}}}}",
        "arrivals": "{orders: {count: 9, gap: 5, spawn: order}}",
    },
}


@pytest.mark.parametrize("changed", ACCEPTED.values(), ids=ACCEPTED)
def test_a_split_with_its_rules_is_accepted(tmp_path, changed):
    assert problem_of(tmp_path, **changed) is None


@pytest.mark.parametrize(
    "settings, message",
    [
        ({"runs": 0}, "run.split.runs"),
        ({"runs": 2, "window": 0}, "run.split.window is above 0, got 0"),
        ({"runs": 2, "window": "soon"}, "run.split.window is seconds or a duration"),
        ({"runs": 2, "share": "variables.stock"}, "run.split.share is a list of names"),
        ({"runs": 2, "own": ["tasks.a", "tasks.a"]}, "own: tasks.a is there twice"),
    ],
)
def test_a_malformed_split_is_refused_when_it_is_made(settings, message):
    with pytest.raises(ValueError, match=message.replace(".", r"\.")):
        Split(**settings)


def test_a_builder_model_is_checked_as_a_blueprint_is():
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_resource("packers", current_cap=1, max_cap=2)
    app.split(runs=2, window="1 hour")
    chosen = parts_of(app).defaults.split
    with pytest.raises(SplitRefused, match="all runs use resources.packers"):
        app._check_split(chosen, 100)
    app.split(runs=2, window="1 hour", own=["resources.packers"])
    app._check_split(parts_of(app).defaults.split, 100)


AS_BEFORE = Template({"a": {"gen": "previous", "path": "a", "default": 1}})


def test_previous_is_refused_where_a_function_can_lead():
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", "constant", value=5, spawn="order")
    app.task(name="order", next=lambda upstream: "pack")(lambda task_id: {"a": 1})
    app.task(name="pack")(lambda task_id: AS_BEFORE)
    app.split(runs=2, window="1 hour")
    with pytest.raises(SplitRefused, match="previous in tasks.pack reads the last"):
        app._check_split(parts_of(app).defaults.split, 100)
    app.split(runs=2, window="1 hour", own=["tasks.pack"])
    app._check_split(parts_of(app).defaults.split, 100)


NUMBERED = Template(
    {"a": {"gen": "expr", "expr": "number"}},
    vars={"number": {"gen": "integer", "bounds": [1, 99], "unique": True}},
)


def test_unique_in_the_vars_of_a_template_is_refused():
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", "constant", value=5, spawn="order")
    app.task(name="order")(lambda task_id: NUMBERED)
    app.split(runs=2, window="1 hour")
    with pytest.raises(SplitRefused, match="unique in tasks.order holds within one"):
        app._check_split(parts_of(app).defaults.split, 100)


LOW_LEVEL = """
from desflow import LowLevelModel, Split

model = LowLevelModel(lambda env, sampler: None, "Shop"{settings})
"""


@pytest.mark.parametrize(
    "settings, factor",
    [
        ("", 1.0),
        (", factor=0", 0),
        (", factor=0.5", 0.5),
        (", split=Split(2, 60)", 0.0),
    ],
)
def test_a_low_level_model_has_a_factor(tmp_path, settings, factor):
    path = tmp_path / "shop.py"
    path.write_text(LOW_LEVEL.replace("{settings}", settings))
    checked = check_file(path)
    assert checked.problem is None
    assert checked.context.factor == factor


def test_a_paced_low_level_model_is_not_split(tmp_path):
    path = tmp_path / "shop.py"
    path.write_text(LOW_LEVEL.replace("{settings}", ", factor=1, split=Split(2, 60)"))
    assert "it needs factor: 0" in check_file(path).problem


def test_a_factor_below_zero_is_refused():
    with pytest.raises(ValueError, match="factor"):
        LowLevelModel(lambda env, sampler: None, "Shop", factor=-1)


def test_a_blueprint_gives_its_line_when_the_command_line_splits_it(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(
        "simulation: {sim_id: Shop, factor: 0}\n"
        "resources:\n  packers: {current_cap: 1, max_cap: 2}\n"
    )
    app = SimulationContext.from_yaml(path)
    with pytest.raises(
        BlueprintError, match=r"shop\.yaml:3: .*run\.split: all runs use"
    ):
        app._check_split(Split(2, 60), 100)


def test_explain_names_the_split(tmp_path):
    from desflow.explain.render import render_terminal

    context = SimulationContext(sim_id="Shop")
    context.add_arrival("orders", "exponential", rate=1.0, spawn="order")

    @context.task(name="order")
    def order(task_id):
        return {}

    assert context.analyze().graph.split is None
    context.split(runs=4, window=3600)
    found = context.analyze()
    assert found.graph.split == "4 runs in step, window 1 hour"
    assert "Split: 4 runs in step, window 1 hour" in render_terminal(found)
