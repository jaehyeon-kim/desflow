"""`discover_order`: the chapter's logs, and traces made from known trees."""

import random
from dataclasses import replace

import pytest

from desflow.mining import Activity, EventLog
from desflow.mining.miner import discover_order, overlapping
from desflow.mining.tree import Kind


def log_of(traces):
    """A log without start times, with one case for each trace of one-letter names."""
    return EventLog(
        tuple(
            Activity(str(case), name, case * 1000.0 + place)
            for case, trace in enumerate(traces)
            for place, name in enumerate(trace)
        )
    )


def timed(*cases):
    """A log of cases, each a mapping of an activity to its start and end."""
    return EventLog(
        tuple(
            Activity(str(case), name, end, start)
            for case, activities in enumerate(cases)
            for name, (start, end) in activities.items()
        )
    )


def order(traces, **options):
    return discover_order(log_of(traces), **options)


# L1, L2 and L5 of van der Aalst, "Foundations of Process Discovery" (pages 38, 41 and
# 66), and the trees of pages 69 and 70. The chapter writes L5's repeated c as a loop
# with a silent body, and here the cases without c are a choice of their own.
@pytest.mark.parametrize(
    "variants, tree",
    [
        ({"abce": 10, "acbe": 5, "ade": 1}, "seq(a, xor(d, par(b, c)), e)"),
        (
            {"abce": 50, "acbe": 40, "abcdbce": 30, "acbdbce": 20, "abcdcbe": 10}
            | {"acbdcbdbce": 10},
            "seq(a, loop(par(b, c), d), e)",
        ),
        (
            {"a": 10, "ab": 8, "acb": 6, "accb": 3, "acccb": 1},
            "seq(a, xor(loop(c, tau), tau), xor(b, tau))",
        ),
    ],
    ids=["L1", "L2", "L5"],
)
def test_the_logs_of_the_chapter(variants, tree):
    found = order([trace for trace, count in variants.items() for _ in range(count)])
    assert str(found.tree) == tree
    assert found.misfits == 0 and found.cases == sum(variants.values())


def test_blocks_count_how_often_the_log_passes():
    # b is done once in 3 cases of 4, and c is repeated in one of them, by way of d
    found = order(["abc", "abc", "ac", "abcdc"]).tree
    assert str(found) == "seq(a, xor(b, tau), loop(c, d))"
    _, choice, loop = found.children
    assert [child.count for child in choice.children] == [3, 1]
    assert (loop.count, [child.count for child in loop.children]) == (4, [5, 1])


def test_a_choice_in_a_loop_counts_each_pass():
    loop = order(["axb", "ayb", "axbraxb", "axbrayb"]).tree
    assert str(loop) == "loop(seq(a, xor(x, y), b), r)"
    choice = loop.children[0].children[1]
    assert {child.name: child.count for child in choice.children} == {"x": 4, "y": 2}


def test_overlap_shows_what_is_parallel_when_the_order_never_changes():
    case = {"a": (0, 1), "b": (1, 4), "c": (2, 5), "d": (5, 6)}
    log = timed(*[case] * 10)
    assert str(discover_order(log).tree) == "seq(a, par(b, c), d)"
    without = log.reduced(starts=False, enabled=False)
    assert str(discover_order(without).tree) == "seq(a, b, c, d)"


def test_overlap_is_a_share_of_the_rarer_activity():
    # b overlaps a in one case of the ten with b, and there are 90 cases without b
    apart, both = {"a": (0, 1), "b": (1, 2)}, {"a": (0, 1), "b": (0.5, 2)}
    log = timed(*[{"a": (0, 1)}] * 90, *[apart] * 9, both)
    assert overlapping(log, 0.1) == set()
    assert overlapping(log, 0.09) == {frozenset("ab")}


def test_an_overlap_that_repeats_in_a_case_is_one_case():
    # b overlaps a five times in one case, and never in the other nine
    odd = [Activity("odd", "a", 100, 0)]
    odd += [Activity("odd", "b", n * 10 + 5, n * 10) for n in range(1, 6)]
    rest = timed(*[{"a": (0, 1), "b": (1, 2)}] * 9).activities
    assert overlapping(EventLog((*odd, *rest)), 0.1) == set()


def test_activities_that_only_touch_do_not_overlap():
    assert overlapping(timed({"a": (0, 1), "b": (1, 1), "c": (1, 2)}), 0) == set()


def test_one_unusual_case_does_not_hide_the_order():
    traces = ["abcd"] * 50 + ["adbc"]
    found = order(traces)
    assert str(found.tree) == "seq(a, b, c, d)" and found.misfits == 1
    # Without the filter, b to d have no order that holds
    assert str(order(traces, noise=0).tree) != "seq(a, b, c, d)"


def test_a_rare_repeat_is_kept_because_a_cut_explains_it():
    found = order(["abc"] * 95 + ["abxbc"] * 5)
    assert str(found.tree) == "seq(a, loop(b, x), c)" and found.misfits == 0


def test_an_activity_once_in_every_case_is_parallel_to_the_rest():
    # x stands anywhere, and a and b have no order that a cut finds
    found = order(["xab", "abx", "bxa", "aabx", "bbax"], noise=0)
    assert found.tree.kind is Kind.PARALLEL and "x" in {
        child.name for child in found.tree.children
    }


def test_a_body_that_repeats_with_nothing_in_between():
    found = order(["ab", "abab", "ababab"])
    assert str(found.tree) == "loop(seq(a, b), tau)"
    assert (found.tree.count, found.tree.children[1].count) == (3, 3)


def test_activities_with_no_order_keep_how_they_follow_each_other():
    found = order(["ab", "bc", "ca"]).tree
    assert str(found) == "any(a, b, c)"
    assert found.follows["", "a"] == 1 and found.follows["a", ""] == 1
    assert order(["ab", "ab", "bc", "ca"]).tree.follows["a", "b"] == 2


def test_activities_skipped_together_are_one_optional_block():
    found = order(["sabce", "sce"] * 50 + ["sbce"])
    assert str(found.tree) == "seq(s, xor(seq(xor(a, tau), b), tau), c, e)"
    assert str(order(["sabce", "sbce", "sace"]).tree) == (
        "seq(s, xor(a, tau), xor(b, tau), c, e)"
    )


@pytest.mark.parametrize("odd", ["abx", "xab"])
def test_a_rare_case_that_starts_or_ends_in_the_repeat_is_a_misfit(odd):
    found = order(["abxab"] * 50 + ["ab"] * 50 + [odd])
    assert str(found.tree) == "loop(seq(a, b), x)" and found.misfits == 1


def test_a_rare_case_that_mixes_two_alternatives_is_a_misfit():
    found = order(["abc", "def"] * 50 + ["adbecf", "fcebda"])
    assert str(found.tree) == "xor(seq(a, b, c), seq(d, e, f))"
    assert found.misfits == 2 and found.lost == ()


def test_an_activity_that_is_not_in_the_tree_is_named():
    found = order(["cbc"] * 50 + ["cacb"])
    assert found.lost == ("a",) and found.misfits == 1


def test_parallel_activities_of_which_one_never_starts_a_case():
    # b never starts a case that has another activity, so it is taken into a branch
    found = order(["bc", "caca", "cbab"], noise=0)
    assert str(found.tree) == (
        "par(loop(c, tau), xor(loop(a, tau), tau), xor(loop(b, tau), tau))"
    )


def test_what_overlaps_is_parallel_even_when_it_never_ends_a_case():
    log = timed({"a": (0, 3), "b": (1, 3), "c": (2, 4)}, {"a": (0, 2)})
    assert str(discover_order(log).tree) == "par(a, xor(b, tau), xor(c, tau))"


def test_one_missing_start_time_does_not_hide_the_overlaps():
    log = timed(*[{"a": (0, 1), "b": (1, 4), "c": (2, 5), "d": (5, 6)}] * 20)
    first, *rest = log.activities
    partly = replace(log, activities=(replace(first, start=None), *rest))
    assert str(discover_order(partly).tree) == "seq(a, par(b, c), d)"


# Traces from known trees


def draw(tree, rng):
    """One trace of a tree, given as nested tuples with an activity as a letter."""
    if isinstance(tree, str):
        return "" if tree == "-" else tree
    kind, *children = tree
    if kind == "xor":
        return draw(rng.choice(children), rng)
    if kind == "seq":
        return "".join(draw(child, rng) for child in children)
    if kind == "loop":
        trace = draw(children[0], rng)
        while rng.random() < 0.4:
            trace += draw(children[1], rng) + draw(children[0], rng)
        return trace
    waiting = [list(draw(child, rng)) for child in children]
    trace = ""
    while any(waiting):
        trace += rng.choice([each for each in waiting if each]).pop(0)
    return trace


def text(tree):
    if isinstance(tree, str):
        return "tau" if tree == "-" else tree
    kind, *children = tree
    if kind in ("seq", "xor"):
        # A block in one of the same kind is one block
        children = [
            inner
            for child in children
            for inner in (child[1:] if child[0] == kind else [child])
        ]
    texts = [text(child) for child in children]
    return f"{kind}({', '.join(sorted(texts) if kind in ('xor', 'par') else texts)})"


SIMPLE = {
    "seq": lambda a, b: ("seq", a, b),
    "xor": lambda a, b: ("xor", a, b),
    "par": lambda a, b: ("par", a, b),
    "loop": lambda a, b: ("loop", a, b),
    "skip": lambda a, b: ("xor", ("seq", a, b), "-"),
    "again": lambda a, b: ("loop", ("seq", a, b), "-"),
}
NESTED = [
    (outer, inner, place)
    for outer in SIMPLE
    for inner in SIMPLE
    for place in (0, 1)
    # A block in one of the same kind is one block
    if outer != inner
]
# A loop with a part that can be left out. The second one has the same traces, and the
# first one can also do `ab` again without `c`
OTHER_TREES = {
    ("loop", "skip", 0): "seq(s, xor(loop(xor(c, seq(a, b)), tau), tau), e)",
    ("loop", "skip", 1): "seq(s, loop(loop(c, tau), seq(a, b)), e)",
}


@pytest.mark.parametrize("outer, inner, place", NESTED)
def test_nested_blocks_are_found_again(outer, inner, place):
    parts = ["c", "c"]
    parts[place] = SIMPLE[inner]("a", "b")
    parts[1 - place] = "c"
    # Between two activities, so the block's own start and end can be seen
    tree = ("seq", "s", SIMPLE[outer](*parts), "e")
    rng = random.Random(7)
    found = order([draw(tree, rng) for _ in range(400)])
    assert found.misfits == 0
    expected = OTHER_TREES.get((outer, inner, place), text(tree))
    assert str(found.tree) == expected
