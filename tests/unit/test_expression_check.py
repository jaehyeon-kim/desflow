"""The checks of expressions that `desflow check` makes: one that fails whenever it is
read is an error, one that may work is not, and a long one is a warning."""

import logging
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from desflow.blueprint import BlueprintError
from desflow.blueprint.build import build, check
from desflow.cli import app
from desflow.core.expressions import ANY_NAME, Expression
from desflow.core.trial import (
    BOOLEAN,
    LIST,
    MAPPING,
    NONE,
    NUMBER,
    TEXT,
    any_of,
    exactly,
    operations,
    trial,
)

ROOT = Path(__file__).resolve().parents[2]
NAMES = {
    "n": NUMBER,
    "text": TEXT,
    "flag": BOOLEAN,
    "items_": LIST,
    "row": MAPPING,
    "maybe": any_of([NUMBER, NONE]),
    "either": any_of([NUMBER, TEXT]),
    "zero": exactly(0),
    "ten": exactly(10),
    "sizes": exactly([1, 2]),
    "prices": exactly({"S": 10}),
}


def problem(text: str):
    return trial(Expression(text, names=ANY_NAME), NAMES)[1]


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("text + 1", 'can only concatenate str (not "int") to str'),
        ("n + text", "unsupported operand"),
        ("n - text", "unsupported operand"),
        ("n < text", "not supported between"),
        ("sqrt(text)", "must be real number"),
        ("-text", "bad operand"),
        ("n + row", "unsupported operand"),
        ("get_key(n, 'a', 0)", "needs a mapping"),
        ("n / zero", "division by zero"),
        ("1 / (ten - 10)", "division by zero"),
        ("clamp(n, 10, 5)", "low 10 and high 5"),
        ("sizes[2]", "index out of range"),
        ("n[0]", "not subscriptable"),
        ("[x + 1 for x in n]", "not iterable"),
        # In a part that may not be read, a type error is one all the same
        ("text + 1 if flag else n", "concatenate"),
        ("flag and text - 1", "unsupported operand"),
        ("clamp(n, 10, 5) if flag else n", "low 10 and high 5"),
    ],
)
def test_an_expression_that_always_fails_is_found(text, reason):
    assert reason in problem(text)


@pytest.mark.parametrize(
    "text",
    [
        "n / n",
        "log(n)",
        "sqrt(n - 5)",
        "text + text",
        "text * 2",
        "either + 1",
        "maybe + 1",
        "attr.size + 1",
        "text + attr.size",
        "payload.total / unknown",
        "n == text",
        "text in items_",
        "clamp(n, n, 5)",
        "clamp(0, -n * 10 ** 10, -2 * 10 ** 9)",
        "clamp(n, ten, n)",
        "max(items_) + 1",
        "sum(items_)",
        "row['size']",
        "items_[3]",
        "[x + 1 for x in items_]",
        "int(text)",
        "range(n)",
        "round(n, 1)",
        "t + pi * e",
        "level.stock - users.desk",
        "len(held(desk)) + running(pack)",
        # The condition keeps the part from failing
        "0 if zero == 0 else n / zero",
        "n / zero if zero else 0",
        "zero > 0 and n / zero > 1",
        "zero == 0 or n / zero > 1",
        "0 if n == 0 else n / zero",
        "flag and n / zero > 1",
        "1 < zero < n / zero",
        # A sample does not hold what the real value holds
        "get_key(row, 'city', None) + '!'",
        "len(get_key(row, text, 0))",
        "get_key(prices, text, None) * 2",
        "max(items_) + [1]",
        "sum(items_) + [1]",
    ],
)
def test_an_expression_that_may_work_is_not_refused(text):
    assert problem(text) is None


@pytest.mark.parametrize(
    ("text", "count"),
    [
        ("n", 0),
        ("n + 1", 1),
        ("-n", 0),
        ("not flag", 1),
        ("0 < n <= 5", 2),
        ("flag and n and text", 2),
        ("round(100 + 20 * sin(2 * pi * t / 86400), 1)", 7),
        ("[x + 1 for x in items_ if x > 0]", 3),
        ("{'a': n * 2} if flag else row", 3),
    ],
)
def test_operations_are_counted(text, count):
    assert operations(Expression(text, names=ANY_NAME)) == count


HEAD = """\
simulation: {sim_id: Shop, factor: 0}
arrivals:
  orders:
    gap: 1 min
    max_events: 2
    spawn: pack
    vars: {code: {gen: uuid}}
    attributes: %s
tasks:
  pack:
    vars:
      name: {gen: one_of, choices: [Ada, Bo]}
      boxes: {gen: integer, bounds: [1, 5]}
      %s
"""


def write(
    folder: Path, more: str = "low: 1", attributes: str = "{size: 1}", end: str = ""
) -> Path:
    if "payload" not in end:
        end = "    payload: {done: true}\n" + end
    path = folder / "model.yaml"
    path.write_text(HEAD % (attributes, more) + end, encoding="utf-8")
    return path


@pytest.mark.parametrize(
    "value",
    [
        '{gen: expr, expr: "name + 1"}',
        '{gen: format, template: "{a}", names: {a: {gen: expr, expr: "name + 1"}}}',
        '{gen: when, condition: "name < 1", then: 1, else: 2}',
        '{gen: when, condition: "boxes > 1", then: {gen: expr, expr: "name / 2"}}',
        '{gen: switch, on: 1, cases: {1: {gen: expr, expr: "name - 1"}}}',
        '{gen: expr, expr: "a + b", names: {a: {gen: now}, b: 3}}',
        '{gen: expr, expr: "a + name", names: {a: {gen: wave, base: 1, amplitude: 1, period: 60}}}',
        '{gen: expr, expr: "a + name", names: {a: {gen: add, args: [1, 2]}}}',
        '{gen: expr, expr: "a + name", names: {a: {gen: sequence}}}',
        '{gen: weighted, options: {1: {gen: expr, expr: "name - 1"}}}',
    ],
)
def test_check_refuses_a_type_error_that_only_a_run_would_find(tmp_path, value):
    path = write(tmp_path, f"wrong: {value}")
    build(path)  # a run starts, and stops when it reaches the expression
    with pytest.raises(BlueprintError, match=r"model\.yaml:14: tasks\.pack\.vars"):
        check(path)


@pytest.mark.parametrize(
    "value",
    [
        '{gen: expr, expr: "boxes / (none + 1)"}',
        '{gen: when, condition: "none > 0", then: {gen: expr, expr: "boxes / none"}}',
        '{gen: expr, expr: "a + 1", names: {a: {gen: one_of, choices: [1, x]}}}',
        '{gen: expr, expr: "a + 1", names: {a: {gen: format_time, format: epoch_s}}}',
        '{gen: expr, expr: "a + 1", names: {a: {gen: sequence}}}',
        '{gen: expr, expr: "a + name", names: {a: {gen: sequence, format: "n-{}"}}}',
        '{gen: expr, expr: "a + 1", names: {a: {gen: attr, name: size}}}',
        '{gen: expr, expr: "a", names: {a: {gen: literal, value: {gen: x}}}}',
        '{gen: repeat, times: "{gen: var, name: none}", value: {gen: expr, expr: "1 / none"}}',
        '{gen: pick, choices: [1, {gen: expr, expr: "1 / none"}]}',
        '{gen: previous, default: {gen: expr, expr: "1 / none"}}',
    ],
)
def test_check_accepts_what_may_work(tmp_path, value):
    check(write(tmp_path, f"none: 0\n      right: {value}"))


@pytest.mark.parametrize(
    ("end", "place"),
    [
        ('    payload: {x: {gen: expr, expr: "name * 1.5"}}\n', "payload.x.expr"),
        ('    fail: "name > 3"\n', "fail"),
        ('    next: {when: [{condition: "name > 3", task: pack}]}\n', "next.when.0"),
        ('    finish_vars: {y: {gen: expr, expr: "name - 1"}}\n', "finish_vars.y"),
    ],
)
def test_check_tries_every_place_of_a_task(tmp_path, end, place):
    with pytest.raises(BlueprintError, match=re.escape(f"tasks.pack.{place}")):
        check(write(tmp_path, end=end))


def test_check_tries_the_attributes_of_an_arrival_and_the_end_of_the_run(tmp_path):
    attributes = '{size: {gen: expr, expr: "code * 1.5"}}'
    end = 'run: {stop: {condition: "t > 1 / 0"}}\n'
    with pytest.raises(BlueprintError) as raised:
        check(write(tmp_path, attributes=attributes, end=end))
    lines = str(raised.value).splitlines()
    assert "arrivals.orders.attributes.size.expr: cannot evaluate" in lines[0]
    assert "run.stop.condition: cannot evaluate" in lines[1]
    assert len(lines) == 2


def test_a_value_that_cannot_be_rounded_is_reported_with_its_place(tmp_path):
    value = '{gen: expr, expr: "1e308 * 10", decimals: 0}'
    with pytest.raises(
        BlueprintError, match=r"vars\.wrong.*cannot round '1e308 \* 10'"
    ):
        check(write(tmp_path, f"wrong: {value}"))


def test_check_runs_no_method_of_a_python_object(tmp_path, monkeypatch):
    (tmp_path / "own_values.py").write_text(
        "class Own:\n    def __add__(self, other):\n        raise SystemExit('ran')\n\n"
        "OWN = Own()\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(tmp_path)
    value = '{gen: expr, expr: "a[0] + 1", names: {a: [!python own_values.OWN]}}'
    check(write(tmp_path, f"right: {value}"))


def test_nested_sums_are_tried_once():
    from desflow.values import trial as values_trial
    from desflow.values.models import Add

    calls = []
    node = 1
    for _ in range(30):
        node = Add.model_construct(gen="add", args=[node, 1])
    real = values_trial._given

    def counted(*args):
        calls.append(1)
        return real(*args)

    values_trial._given = counted
    try:
        assert values_trial.trial_value(node, (), {}, []) == NUMBER
    finally:
        values_trial._given = real
    assert len(calls) == 30


def test_the_command_reports_the_error_and_starts_no_run(tmp_path):
    path = write(tmp_path, 'wrong: {gen: expr, expr: "name + 1"}')
    result = CliRunner().invoke(app, ["check", str(path)])
    assert result.exit_code == 1
    assert "cannot evaluate 'name + 1'" in result.output


def test_a_long_expression_is_a_warning(tmp_path, caplog):
    text = "boxes * 2 + boxes * 3 + boxes * 4"
    path = write(tmp_path, f'x: {{gen: expr, expr: "{text} + 1"}}')
    with caplog.at_level(logging.WARNING):
        check(path)
    assert [record.getMessage() for record in caplog.records] == [
        f"{path}:14: tasks.pack.vars.x.expr: this expression has 6 operations; "
        "name part of it as a var"
    ]
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        build(path)  # a run does not warn
        check(write(tmp_path, f'x: {{gen: expr, expr: "{text}"}}'))
    assert not caplog.records


def test_a_place_that_reads_no_var_is_not_told_to_use_one(tmp_path, caplog):
    end = 'run: {stop: {condition: "t > 1 + 2 + 3 + 4 + 5 + 6"}}\n'
    with caplog.at_level(logging.WARNING):
        check(write(tmp_path, end=end))
    assert not caplog.records


BLUEPRINTS = sorted(
    path
    for folder in ("docs/snippets", "examples")
    for path in (ROOT / folder).rglob("*.yaml")
    # Shows on purpose what makes a file hard to read
    if path.name != "form_builder_fits.yaml"
)


def test_no_blueprint_of_the_docs_has_a_problem_or_a_long_expression():
    from desflow.blueprint.build import load_blueprint
    from desflow.blueprint.expression_check import (
        expression_problems,
        long_expressions,
    )

    checked = 0
    found = []
    for path in BLUEPRINTS:
        try:
            blueprint = load_blueprint(path).blueprint
        except (BlueprintError, ImportError, ValueError):
            continue  # a part of a file, or one that shows an error
        checked += 1
        found += [(path.name, *p) for p in expression_problems(blueprint)]
        found += [(path.name, *p) for p in long_expressions(blueprint)]
    assert checked > 100
    assert found == []


def test_an_egress_condition_that_always_fails_is_an_error(tmp_path):
    file = tmp_path / "shop.yaml"
    text = """
simulation: {sim_id: Shop, factor: 0}
arrivals: {orders: {gap: 1, spawn: pack}}
tasks: {pack: {payload: {n: 1}}}
egress:
  - {type: Console, when: {expr: "record.value.n + ('x' + 1)"}}
run: {until: 5}
"""
    file.write_text(text)
    with pytest.raises(BlueprintError, match="cannot evaluate"):
        check(file)
    file.write_text(text.replace("('x' + 1)", "1 > 1"))
    check(file)


@pytest.mark.parametrize(
    "text", ["[1 / 0 for x in []]", "[1 / 0 for x in [1] if 1 > 2]"]
)
def test_a_list_that_runs_nothing_has_no_problem(text):
    assert problem(text) is None
