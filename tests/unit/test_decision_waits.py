"""The order of the answers of many open decisions, and how long each is waited for."""

import time
from collections import Counter

import pytest
from test_decisions import Asked, Shop

from desflow import SimulationContext
from desflow.core import decisions


@pytest.fixture(autouse=True)
def warn_again():
    decisions._WARNED.clear()


def open_at_once(source, orders):
    """A shop whose orders all ask at the time 0."""
    shop = Shop(source, orders=orders, clerks=orders)
    shop.gap = 0
    return shop


def test_more_than_nine_answers_apply_in_the_order_of_the_requests():
    """As text, the number 10 at the end of a request's id comes before 2."""
    waiting = []

    async def last_first(request, answer):
        waiting.append(request)
        if len(waiting) == 25:
            for one in reversed(waiting):
                answer(one["id"], one["send"]["amount"])

    shop = open_at_once(Asked(last_first), 25)
    shop.context.run()
    assert shop.verdicts == list(range(25))
    assert [value["key"] for value in shop.decided()] == [
        f"order-{number}" for number in range(25)
    ]


def test_an_open_decision_is_not_looked_at_again_for_each_answer():
    looked = Counter()

    class Source(Asked):
        """Counts how often the run reads its limit, which it does for each request
        that it looks at."""

        @property
        def wait_limit(self):
            looked["times"] += 1
            return 60.0

        @wait_limit.setter
        def wait_limit(self, _):
            pass

    async def accept(request, answer):
        answer(request["id"], "accept")

    shop = open_at_once(Source(accept), 300)
    shop.context.run()
    assert shop.verdicts == ["accept"] * 300
    # One look at each of those still open, after each answer, would be 45,000
    assert looked["times"] < 5000


def test_each_source_has_its_own_limit(caplog):
    """The requests without an answer lie behind and between those with one."""

    async def even_only(request, answer):
        if request["send"]["amount"] % 2 == 0:
            answer(request["id"], "accept")

    async def silent(request, answer):
        pass

    quick, slow = Asked(silent, wait_limit=0.1), Asked(even_only, wait_limit=0.6)
    shop = open_at_once(slow, 6)
    context = shop.context
    context.add_decision("quick", quick)
    seen = []

    @context.task(name="ask", decide={"from": "quick", "into": "v", "default": "no"})
    def ask(_task_id, entity):
        seen.append(entity.attributes["v"])
        return {}

    @context.add_process
    def more(context):
        for number in range(3):
            context.spawn(ask(number, entity=shop.entity(100 + number)))
        yield context.env.timeout(0)

    began = time.monotonic()
    context.run()
    assert time.monotonic() - began >= 0.6
    assert shop.verdicts == ["accept", "none"] * 3
    assert seen == ["no"] * 3
    assert "none came in 0.1 real seconds" in caplog.text
    sources = Counter(value["source"] for value in shop.decided())
    assert sources == {"answer": 3, "default": 6}


def test_a_source_that_stops_ends_the_wait_for_its_requests_alone():
    async def stop(request, answer):
        raise ConnectionError("refused")

    async def accept(request, answer):
        answer(request["id"], "accept")

    shop = open_at_once(Asked(accept), 3)
    context: SimulationContext = shop.context
    context.add_decision("gone", Asked(stop))
    seen = []

    @context.task(name="ask", decide={"from": "gone", "into": "v", "default": "no"})
    def ask(_task_id, entity):
        seen.append(entity.attributes["v"])
        return {}

    @context.add_process
    def more(context):
        for number in range(3):
            context.spawn(ask(number, entity=shop.entity(100 + number)))
        yield context.env.timeout(0)

    began = time.monotonic()
    context.run()
    assert time.monotonic() - began < 30  # the limit of each source is 60 s
    assert shop.verdicts == ["accept"] * 3 and seen == ["no"] * 3
