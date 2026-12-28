"""Decisions: a task asks a source outside the model and goes on with the answer."""

import asyncio
import datetime
import enum
import itertools
import json
import queue
import threading
import time
from decimal import Decimal
from types import SimpleNamespace

import pytest

from desflow import DecisionLog, DynamicRealtimeEnvironment, ParquetStorageEgress
from desflow import KafkaDecisions, PythonDecisions, SimulationContext
from desflow.blueprint.build import check
from desflow.connectors.decisions.base import BaseDecisions
from desflow.connectors.egress.base import BaseEgress
from desflow.core import decisions
from desflow.core.observer import RunObserver
from desflow.values.models import Expr, Lookup


@pytest.fixture(autouse=True)
def warn_again():
    decisions._WARNED.clear()


class Records(BaseEgress):
    """Keeps the event records of a run."""

    def __init__(self):
        self.records = []

    async def run(self, egress_queue):
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.01)
                continue
            self.records += [r for r in batch if r["stream_type"] == "event"]


class Asked(BaseDecisions):
    """A source that answers through a function `(request, answer)` of the test."""

    def __init__(self, react, needs_ingress=False, wait_limit=60.0):
        self.react = react
        self.needs_ingress = needs_ingress
        self.wait_limit = wait_limit

    async def run(self, requests, answer):
        while True:
            await self.react(await requests.get(), answer)


def over(limit):
    """A reviewer that rejects an amount above a limit."""

    def review(request):
        return "reject" if request["send"]["amount"] > limit else "accept"

    return review


class Shop:
    """Orders of amount 0, 1, 2 and so on, 10 s apart, that one clerk reviews."""

    def __init__(
        self, source, orders=3, clerks=1, service=1.0, settings=None, **decide
    ):
        settings = {"sim_id": "Shop", "factor": 0, "strict": False, **(settings or {})}
        self.context = context = SimulationContext(**settings)
        context.add_resource("clerks", clerks, clerks)
        context.add_decision("reviewer", source)
        self.sink = Records()
        context.add_egress(self.sink)
        self.seen = []
        given = {
            "from": "reviewer",
            "send": {"amount": Expr(gen="expr", expr="attr.amount")},
            "into": "verdict",
            "default": "none",
            **decide,
        }

        @context.task(
            name="review", resource_id="clerks", service_time=service, decide=given
        )
        def review(_task_id, entity):
            self.seen.append(
                (entity.key, entity.attributes["verdict"], context.env.now)
            )
            return {"verdict": entity.attributes["verdict"]}

        self.orders = orders

        @context.add_process
        def arrive(context):
            for number in range(self.orders):
                context.spawn(review(number, entity=self.entity(number)))
                yield context.env.timeout(self.gap)

    gap = 10

    def entity(self, number):
        from desflow import Entity

        return Entity(
            arrival="orders", key=f"order-{number}", attributes={"amount": number}
        )

    @property
    def verdicts(self):
        return [verdict for _, verdict, _ in self.seen]

    def decided(self):
        rows = [json.loads(json.dumps(r, default=str)) for r in self.sink.records]
        return [r["value"] for r in rows if r["value"].get("status") == "decided"]


def test_a_task_goes_on_with_the_answer():
    shop = Shop(PythonDecisions(over(1)))
    shop.context.run()
    assert shop.seen == [
        ("order-0", "accept", 0),
        ("order-1", "accept", 10),
        ("order-2", "reject", 20),
    ]
    assert shop.decided()[2] == {
        "status": "decided",
        "key": "order-2",
        "visit": 1,
        "request": 1,
        "task": "review",
        "asked_at": 20.0,
        "answered_at": 20.0,
        "answer": "reject",
        "source": "answer",
    }


def test_a_plain_function_runs_outside_the_thread_of_the_simulation():
    threads = []

    def review(request):
        threads.append(threading.current_thread())
        return "accept"

    Shop(PythonDecisions(review), orders=1).context.run()
    assert threads and threads[0] is not threading.current_thread()


def test_an_async_function_answers_several_requests_at_once():
    running, most = [], []

    async def review(request):
        running.append(request["id"])
        most.append(len(running))
        await asyncio.sleep(0.05)
        running.remove(request["id"])
        return request["send"]["amount"]

    shop = Shop(PythonDecisions(review, max_in_flight=3), clerks=3)
    shop.gap = 0
    shop.context.run()
    assert shop.verdicts == [0, 1, 2] and max(most) == 3


def test_answers_apply_in_the_order_of_the_requests():
    waiting = []

    async def last_first(request, answer):
        waiting.append(request)
        if len(waiting) == 3:
            for one in reversed(waiting):
                answer(one["id"], one["send"]["amount"])

    shop = Shop(Asked(last_first), clerks=3)
    shop.gap = 0
    shop.context.run()
    assert shop.verdicts == [0, 1, 2]


def test_the_request_holds_what_the_answer_needs():
    got = []

    def review(request):
        got.append(request)
        return 1

    Shop(PythonDecisions(review), orders=1).context.run()
    assert got[0].pop("id").endswith("-1")
    assert got == [
        {
            "key": "order-0",
            "visit": 1,
            "task": "review",
            "sim_ts": 0.0,
            "send": {"amount": 0},
        }
    ]


def test_a_function_that_raises_gives_the_default(caplog):
    shop = Shop(PythonDecisions(lambda request: 1 / 0), orders=1)
    shop.context.run()
    assert shop.verdicts == ["none"] and shop.decided()[0]["source"] == "default"
    assert "ZeroDivisionError" in caplog.text


@pytest.mark.parametrize("error", [asyncio.CancelledError, SystemExit, StopIteration])
@pytest.mark.parametrize("plain", [True, False])
def test_an_error_of_any_kind_gives_the_default(error, plain, caplog):
    def fail(request):
        raise error

    async def fail_async(request):
        raise error

    source = PythonDecisions(fail if plain else fail_async)
    shop = Shop(source, orders=2, settings=PACED)
    shop.context.run()
    assert shop.verdicts == ["none", "none"]
    assert "Decisions 'reviewer' gave no answer" in caplog.text


def test_a_request_kafka_refuses_for_its_size_holds_up_no_other(monkeypatch, caplog):
    from aiokafka.errors import MessageSizeTooLargeError

    from desflow.connectors.decisions import kafka

    messages = asyncio.Queue()

    class Client:
        """The consumer and the producer of a broker, with a program that answers."""

        def __init__(self, *topics, **settings):
            pass

        async def start(self):
            pass

        stop = start

        def assignment(self):
            return []

        async def send(self, topic, value, key):
            request = json.loads(value)
            if request["send"]["amount"] == 0:
                raise MessageSizeTooLargeError("too large")
            answer = {"id": request["id"], "value": "accept"}
            return asyncio.ensure_future(messages.put(json.dumps(answer)))

        async def __aiter__(self):
            for offset in itertools.count():
                value = await messages.get()
                yield SimpleNamespace(
                    topic="answers", partition=0, offset=offset, value=value
                )

    monkeypatch.setattr(kafka, "AIOKafkaConsumer", Client)
    monkeypatch.setattr(kafka, "AIOKafkaProducer", Client)
    source = KafkaDecisions("b", "requests", "answers", topic_policy="manual")
    shop = Shop(source, orders=3)
    shop.context.run()
    assert shop.verdicts == ["none", "accept", "accept"]
    assert "the request is too large" in caplog.text


@pytest.mark.parametrize("wait_limit", ["5", -1, 0, float("nan")])
def test_a_wrong_wait_limit_is_refused(wait_limit):
    with pytest.raises(ValueError, match="wait_limit is a number of seconds above 0"):
        PythonDecisions(over(1), wait_limit=wait_limit)
    with pytest.raises(ValueError, match="wait_limit is a number of seconds above 0"):
        KafkaDecisions("b", "requests", "answers", wait_limit=wait_limit)


@pytest.mark.parametrize("setting", ["group_id", "acks"])
def test_a_setting_only_one_kafka_client_takes_is_refused(setting):
    with pytest.raises(ValueError, match=f"{setting} is not a setting of AIOKafka"):
        KafkaDecisions("b", "requests", "answers", **{setting: "all"})


def test_each_answer_is_kept_as_it_was_given():
    state = {"count": 0}

    async def count(request, answer):
        state["count"] += 1
        answer(request["id"], state)

    class AtOnce(Shop):
        gap = 0

    shop = AtOnce(Asked(count), orders=3, clerks=3)
    shop.context.run()
    assert shop.verdicts == [{"count": 1}, {"count": 2}, {"count": 3}]


def test_a_request_can_send_what_an_earlier_task_published():
    asked = []

    def review(request):
        asked.append(request["send"]["weight"])
        return "accept"

    weight = Lookup(gen="lookup", task="weigh", path="weight", strategy="last")
    shop = Shop(PythonDecisions(review), orders=3, send={"weight": weight})
    context = shop.context

    @context.task(name="weigh", service_time=0)
    def weigh(_task_id):
        return {"weight": 7}

    @context.add_process
    def first(context):
        context.spawn(weigh(0))
        yield context.env.timeout(0)

    context.run()
    # The first order comes before anything is weighed, so it is dropped
    assert asked == [7, 7] and [key for key, *_ in shop.seen] == [
        "order-1",
        "order-2",
    ]


def test_wait_limit_bounds_the_wait_at_factor_0(caplog):
    async def silent(request, answer):
        pass

    shop = Shop(Asked(silent, wait_limit=0.1), orders=2)
    shop.context.run()
    assert shop.verdicts == ["none", "none"]
    assert "none came in 0.1 real seconds" in caplog.text


def test_a_source_that_stops_gives_the_default_at_once(caplog):
    async def stop(request, answer):
        raise ConnectionError("refused")

    shop = Shop(Asked(stop), orders=3)
    began = time.monotonic()
    shop.context.run()
    assert shop.verdicts == ["none"] * 3 and time.monotonic() - began < 10
    assert "Decisions 'reviewer' stopped: refused" in caplog.text


def test_an_answer_nobody_waits_for_is_dropped(caplog):
    async def stray(request, answer):
        answer("another-run-1", "reject")
        answer(request["id"], "accept")

    shop = Shop(Asked(stray), orders=1)
    shop.context.run()
    assert shop.verdicts == ["accept"]
    assert "Dropped the answer of request 'another-run-1'" in caplog.text


PACED = {"factor": 0.01}


def test_the_clock_of_a_paced_run_goes_on():
    async def slow(request, answer):
        await asyncio.sleep(0.2)
        answer(request["id"], "accept")

    shop = Shop(Asked(slow), orders=1, settings=PACED)
    shop.context.run()
    ((_, verdict, when),) = shop.seen
    assert verdict == "accept" and when >= 19  # 0.2 s at 100 s to the real second
    assert shop.decided()[0]["answered_at"] == when


def test_timeout_gives_the_default_and_a_late_answer_is_dropped(caplog):
    async def late(request, answer):
        await asyncio.sleep(0.3)
        answer(request["id"], "accept")

    shop = Shop(Asked(late), orders=1, service=60.0, settings=PACED, timeout=5)
    shop.context.run()
    assert shop.seen == [("order-0", "none", 5)]
    assert shop.decided()[0]["source"] == "default"
    assert "which is not open; 1 dropped so far" in caplog.text


def test_a_run_does_not_go_on_for_a_timeout_whose_answer_has_come():
    shop = Shop(PythonDecisions(over(1)), orders=1, settings=PACED, timeout=3600)
    shop.context.run()
    assert shop.verdicts == ["accept"] and shop.context.env.now < 1800


@pytest.mark.parametrize("policy, asks", [("resume", 2), ("abandon", 1)])
def test_an_interrupt_ends_the_request_and_a_resumed_task_asks_again(policy, asks):
    got = []

    async def second(request, answer):
        got.append(request)
        if len(got) == 2:
            answer(request["id"], "accept")

    context = SimulationContext(sim_id="Shop", factor=0.01, strict=False)
    context.add_decision("reviewer", Asked(second))
    seen = []

    @context.task(
        name="review",
        service_time=1,
        on_interrupt=policy,
        decide={"from": "reviewer", "into": "verdict", "timeout": 100},
    )
    def review(_task_id, entity):
        seen.append(entity.attributes["verdict"])
        return {}

    context.add_step(at=20, interrupt={"task": "review"})

    @context.add_process
    def start(context):
        context.spawn(review(1))
        yield context.env.timeout(30)

    context.run(until=150 if policy == "abandon" else None)
    assert len(got) == asks
    assert seen == (["accept"] if policy == "resume" else [])
    assert {request["visit"] for request in got} == {1}


def test_a_log_repeats_the_answers_and_their_delays(tmp_path):
    async def slow(request, answer):
        await asyncio.sleep(0.05)
        answer(request["id"], f"v{request['send']['amount']}")

    first = Shop(Asked(slow), settings=PACED)
    first.context.run()
    path = tmp_path / "events.jsonl"
    path.write_text(
        "".join(json.dumps(r, default=str) + "\n" for r in first.sink.records)
    )
    for source in (path, tmp_path):
        again = Shop(DecisionLog(source))
        again.context.run()
        assert again.verdicts == ["v0", "v1", "v2"]
        times = [when for _, _, when in first.seen]
        assert [when for _, _, when in again.seen] == pytest.approx(times)
        assert {one["source"] for one in again.decided()} == {"log"}


def records_of(sink):
    """The event records of a run, without what differs in each run: the real time in a
    timestamp, and whether an answer came from the source or from the log."""
    rows = json.loads(json.dumps(sink.records, default=str))
    for row in rows:
        del row["timestamp"]
        row["value"].pop("source", None)
    return rows


def repeats(model, source):
    """Runs a model with a source, and again with the log of that run, and checks that
    the two give the same records. Returns those of the first run."""
    first = model(source)
    assert records_of(model(DecisionLog(first.records))) == records_of(first)
    return records_of(first)


def statuses(records):
    return [r["value"]["status"] for r in records if "asked_at" in r["value"]]


def tie(source):
    """An order that asks and one that is labelled reach one desk at the same time."""
    context = SimulationContext(sim_id="Shop", factor=0)
    context.add_decision("reviewer", source)
    context.add_resource("desk", 1, 1)
    sink = Records()
    context.add_egress(sink)

    @context.task(name="ask", decide={"from": "reviewer", "into": "v"}, next="serve")
    def ask(_task_id, entity):
        return {}

    @context.task(name="label", service_time=0, next="weigh")
    def label(_task_id, entity):
        return {}

    @context.task(name="weigh", service_time=0, next="serve")
    def weigh(_task_id, entity):
        return {}

    @context.task(name="serve", resource_id="desk", service_time=5)
    def serve(_task_id, entity):
        return {"served": entity.key}

    @context.add_process
    def start(context):
        for number in range(3):
            context.spawn(ask(number))
            context.spawn(label(number))
            yield context.env.timeout(10)

    context.run()
    return sink


def test_a_log_serves_orders_at_equal_times_as_the_first_run_did():
    repeats(tie, PythonDecisions(lambda request: "yes"))


@pytest.mark.parametrize("factor", [0, 0.001])
def test_a_log_repeats_every_record_with_a_warm_up(factor):
    def shop(source):
        settings = {"factor": factor, "warmup": 15, "random_seed": 3}
        shop = Shop(source, orders=8, clerks=2, service=7.7, settings=settings)
        shop.gap = 3.3
        shop.context.run()
        return shop.sink

    async def some(request, answer):
        await asyncio.sleep(0.002)
        answer(request["id"], request["send"]["amount"])

    assert len(statuses(repeats(shop, Asked(some)))) == 8


def test_a_log_repeats_timeouts():
    async def never(request, answer):
        pass

    def shop(source):
        shop = Shop(source, orders=6, clerks=2, service=0.7, settings=PACED, timeout=5)
        shop.gap = 2.5
        shop.context.run()
        return shop.sink

    assert statuses(repeats(shop, Asked(never))) == ["decided"] * 6


@pytest.mark.parametrize(
    "policy, ended",
    [("resume", ["undecided", "decided"]), ("abandon", ["undecided"])],
)
def test_a_log_repeats_a_request_that_was_interrupted(policy, ended):
    async def second(request, answer):
        if request["sim_ts"] >= 20:
            answer(request["id"], "accept")

    def model(source):
        context = SimulationContext(sim_id="Shop", factor=0.01, strict=False)
        context.add_decision("reviewer", source)
        sink = Records()
        context.add_egress(sink)

        @context.task(
            name="review",
            service_time=1,
            on_interrupt=policy,
            decide={"from": "reviewer", "into": "verdict", "default": "none"},
        )
        def review(_task_id, entity):
            return {"verdict": entity.attributes["verdict"]}

        context.add_step(at=20, interrupt={"task": "review"})

        @context.add_process
        def start(context):
            context.spawn(review(1))
            yield context.env.timeout(30)

        context.run()
        return sink

    assert statuses(repeats(model, Asked(second))) == ended


def test_a_log_repeats_requests_that_ended_at_one_time():
    """Three interrupts at one time end three requests, two of them alike."""

    async def never(request, answer):
        pass

    def model(source):
        context = SimulationContext(sim_id="Shop", factor=0.01, strict=False)
        context.add_decision("reviewer", source)
        sink = Records()
        context.add_egress(sink)

        @context.task(
            name="review",
            service_time=1,
            on_interrupt="resume",
            decide={"from": "reviewer", "into": "verdict", "default": "none"},
        )
        def review(_task_id, entity):
            return {"verdict": entity.attributes["verdict"]}

        for _ in range(3):
            context.add_step(at=5, interrupt={"task": "review"})

        @context.add_process
        def start(context):
            context.spawn(review(1))
            yield context.env.timeout(5)
            for _ in range(3):
                yield context.env.timeout(0)

        context.run(until=40)
        return sink

    records = [
        r["value"] for r in repeats(model, Asked(never)) if "asked_at" in r["value"]
    ]
    assert [one["request"] for one in records] == [1, 2, 3, 4]
    assert [one["ended_at"] for one in records] == [5, 5, 5, 40]


class Verdict(enum.Enum):
    ACCEPT = "accept"


@pytest.mark.parametrize(
    "answer, given",
    [
        (Verdict.ACCEPT, "accept"),
        (Decimal("450.5"), "450.5"),
        (("a", 1), ["a", 1]),
        ({1: datetime.date(2026, 12, 25)}, {"1": "2026-12-25"}),
        (float("nan"), None),
    ],
)
def test_a_task_gets_what_the_record_of_its_answer_holds(answer, given):
    first = Shop(PythonDecisions(lambda request: answer), orders=1)
    first.context.run()
    again = Shop(DecisionLog(first.sink.records), orders=1)
    again.context.run()
    assert first.verdicts == again.verdicts == [given]
    assert [one["answer"] for one in first.decided()] == [given]


def test_an_answer_no_record_can_hold_is_the_default(caplog):
    shop = Shop(PythonDecisions(lambda request: object()), orders=1)
    shop.context.run()
    assert shop.verdicts == ["none"]
    assert "a record cannot hold the answer, a object" in caplog.text


@pytest.mark.parametrize("fails", [False, True])
def test_an_entity_that_changes_its_answer_changes_no_other(fails):
    def plan(source):
        context = SimulationContext(sim_id="Shop", factor=0, strict=False)
        context.add_decision("planner", source)
        sink, seen = Records(), []
        context.add_egress(sink)
        decide = {"from": "planner", "into": "plan", "default": ["a", "b"]}

        @context.task(name="go", service_time=1, decide=decide)
        def go(_task_id, entity):
            seen.append(list(entity.attributes["plan"]))
            entity.attributes["plan"].pop()
            return {}

        @context.add_process
        def start(context):
            for number in range(2):
                context.spawn(go(number))
                yield context.env.timeout(3)

        context.run()
        return seen, sink.records

    def answer(request):
        if fails:
            raise ValueError("no plan")
        return ["a", "b"]

    seen, records = plan(PythonDecisions(answer))
    log = DecisionLog(records)
    assert [seen, plan(log)[0], plan(log)[0]] == [[["a", "b"], ["a", "b"]]] * 3


def test_a_log_repeats_a_request_that_a_preemption_ended():
    async def later(request, answer):
        if request["key"] == "rush" or request["sim_ts"] > 3:
            answer(request["id"], request["key"])

    def model(source):
        from desflow import Entity

        context = SimulationContext(sim_id="Shop", factor=0.01, strict=False)
        context.add_decision("reviewer", source)
        context.add_resource("clerk", 1, 1, queue="priority", preempt=True)
        sink = Records()
        context.add_egress(sink)

        @context.task(
            name="review",
            resource_id="clerk",
            service_time=2,
            priority=lambda _, attributes: attributes["rank"],
            decide={"from": "reviewer", "into": "verdict", "default": "none"},
        )
        def review(_task_id, entity):
            return {"verdict": entity.attributes["verdict"]}

        @context.add_process
        def start(context):
            for rank, key in ((1, "plain"), (0, "rush")):
                entity = Entity(arrival="orders", key=key, attributes={"rank": rank})
                context.spawn(review(key, entity=entity))
                yield context.env.timeout(3)

        context.run()
        return sink

    ended = statuses(repeats(model, Asked(later)))
    assert ended == ["undecided", "decided", "decided"]


def test_a_request_open_at_the_end_is_open_in_the_log_too(caplog):
    async def never(request, answer):
        pass

    def model(source):
        shop = Shop(source, orders=1, settings=PACED)
        shop.context.run(until=20)
        assert shop.seen == []
        return shop.sink

    (record,) = [r for r in repeats(model, Asked(never)) if "asked_at" in r["value"]]
    assert record["value"] == {
        "status": "undecided",
        "key": "order-0",
        "visit": 1,
        "request": 1,
        "task": "review",
        "asked_at": 0.0,
        "ended_at": 20.0,
    }
    assert "The run ended with 1 decisions open" in caplog.text


def test_a_log_leaves_out_events_of_the_model_with_the_same_status():
    own = {"stream_type": "event", "value": {"status": "decided", "order": 3}}
    first = Shop(PythonDecisions(over(1)))
    first.context.run()
    again = Shop(DecisionLog([own, *first.sink.records]))
    again.context.run()
    assert again.verdicts == ["accept", "accept", "reject"]
    with pytest.raises(ValueError, match="holds no decision"):
        DecisionLog([own])


def test_a_log_of_two_runs_is_refused_and_one_run_twice_is_not():
    records = []
    for limit in (0, 1):
        shop = Shop(PythonDecisions(over(limit)))
        shop.context.run()
        records.append(shop.sink.records)
    with pytest.raises(ValueError, match="more than one run: 'order-1' at task"):
        DecisionLog([*records[0], *records[1]])
    DecisionLog([*records[0], *records[0]])


def test_a_log_can_be_the_parquet_files_of_a_sink(tmp_path):
    first = Shop(PythonDecisions(over(1)))
    first.context.add_egress(ParquetStorageEgress(str(tmp_path / "events.parquet")))
    first.context.run()
    again = Shop(DecisionLog(tmp_path))
    again.context.run()
    assert again.verdicts == ["accept", "accept", "reject"]


def test_a_folder_with_both_kinds_of_file_gives_the_exact_answers(tmp_path):
    """Parquet gives each answer the fields of all of them."""
    plans = [{"box": 1}, {"van": "x"}, {}]
    first = Shop(PythonDecisions(lambda r: plans[r["send"]["amount"]]))
    first.context.add_egress(ParquetStorageEgress(str(tmp_path / "events.parquet")))
    first.context.run()
    (tmp_path / "events.jsonl").write_text(
        "".join(json.dumps(r, default=str) + "\n" for r in first.sink.records)
    )
    again = Shop(DecisionLog(tmp_path))
    again.context.run()
    assert again.verdicts == plans


def test_a_decision_the_log_lacks_is_the_default(caplog):
    first = Shop(PythonDecisions(over(1)), orders=2)
    first.context.run()
    again = Shop(DecisionLog(first.sink.records), orders=3)
    again.context.run()
    assert again.verdicts == ["accept", "accept", "none"]
    assert "no decision for 'order-2' at task 'review', visit 1" in caplog.text


def test_a_log_without_decisions_is_refused(tmp_path):
    with pytest.raises(ValueError, match="holds no decision"):
        DecisionLog([{"stream_type": "event", "value": {"status": "queued"}}])
    path = tmp_path / "log.jsonl"
    path.write_text("{oops\n")
    with pytest.raises(ValueError, match="line 1: it is not JSON"):
        DecisionLog(path)
    with pytest.raises(ValueError, match="could not be read"):
        DecisionLog(tmp_path / "none.jsonl")


def test_decisions_of_the_warm_up_are_recorded():
    shop = Shop(PythonDecisions(over(9)), settings={"warmup": 15})
    shop.context.run()
    assert [one["asked_at"] for one in shop.decided()] == [0.0, 10.0, 20.0]
    others = [r for r in shop.sink.records if r["value"].get("status") != "decided"]
    assert others and min(record["sim_ts"] for record in others) >= 15


def test_a_run_without_ingress_asks_nobody_outside(caplog):
    async def never(request, answer):
        raise AssertionError("asked")

    shop = Shop(Asked(never, needs_ingress=True), orders=2)
    shop.context.start(ingress=False)
    shop.context.finish()
    shop.context.close()
    assert shop.verdicts == ["none", "none"]
    assert caplog.text.count("this run has no ingress") == 1


def test_a_backfill_waits_and_the_live_part_does_not():
    from datetime import datetime, timedelta, timezone

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    settings = {
        "logical_start_time": start,
        "go_live_at": start + timedelta(seconds=0.5),
    }

    async def slow(request, answer):
        await asyncio.sleep(0.2)
        answer(request["id"], "accept")

    shop = Shop(Asked(slow), orders=2, settings=settings)
    shop.gap = 1
    shop.context.run()
    (_, _, before), (_, _, after) = shop.seen
    assert before == 0 and after >= 1.15


def test_the_observer_is_called_during_the_wait():
    calls = []

    async def slow(request, answer):
        await asyncio.sleep(0.5)
        answer(request["id"], "accept")

    shop = Shop(Asked(slow), orders=1)
    shop.context._defaults.observer = RunObserver(
        on_record=lambda record: None,
        before_step=lambda: calls.append("step"),
        while_waiting=lambda: calls.append("wait") or True,
        on_close=lambda: None,
    )
    shop.context.run()
    assert calls.count("wait") >= 3 and "wait,step" in ",".join(calls)


def test_a_parameter_changed_during_the_wait_applies_to_the_service():
    async def slow(request, answer):
        await asyncio.sleep(0.4)
        answer(request["id"], "accept")

    context = SimulationContext(sim_id="Shop", factor=0)
    context.add_decision("reviewer", Asked(slow))
    context.add_service("check", "constant", value=1)
    ended, waits = [], []

    @context.task(
        name="review", service_id="check", decide={"from": "reviewer", "into": "v"}
    )
    def review(_task_id, entity):
        return {"v": entity.attributes["v"]}

    @context.add_process
    def start(context):
        yield context.spawn(review(1))
        ended.append(context.env.now)

    def change():
        if len(waits) == 1:
            context.env.registry.update("Shop.service.check.value", 7)

    context._defaults.observer = RunObserver(
        on_record=lambda record: None,
        before_step=change,
        while_waiting=lambda: waits.append(1) or True,
        on_close=lambda: None,
    )
    context.run()
    assert waits and ended == [7]


def test_a_request_cancelled_while_a_change_is_told_ends_no_run():
    async def slow(request, *_):
        await asyncio.sleep(0.4)
        return "yes"

    env = DynamicRealtimeEnvironment(factor=0)
    waits, asked, got = [], [], []

    def step():
        if len(waits) == 1:
            env.notify_change()  # as a parameter that the server changes does

    env._observe(
        RunObserver(
            on_record=lambda record: None,
            before_step=step,
            while_waiting=lambda: waits.append(1) or True,
            on_close=lambda: None,
        )
    )
    env.setup_decisions({"reviewer": PythonDecisions(slow)})
    env.watch_changes(lambda: asked[0].cancel())

    def order(number):
        asked.append(env.decide("reviewer", {"n": number}, key=number, task="t"))
        got.append((number, (yield asked[-1])))

    env.process(order(0))
    env.process(order(1))
    try:
        env.run(until=5)
    finally:
        env.teardown()
    assert waits and got == [(1, "yes")]


def test_a_low_level_process_asks_through_the_environment():
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_decisions({"reviewer": PythonDecisions(over(1))})
    found = []

    def order(number):
        verdict = yield env.decide(
            "reviewer", {"amount": number}, key=number, task="review"
        )
        found.append((number, verdict))

    for number in range(3):
        env.process(order(number))
    env.run()
    env.teardown()
    assert found == [(0, "accept"), (1, "accept"), (2, "reject")]


@pytest.mark.parametrize(
    "decide, message",
    [
        ({"into": "a"}, "decide needs from"),
        ({"from": "r"}, "decide needs into"),
        ({"from": "r", "into": "a", "wait": 1}, "a mapping of from, into"),
        ({"from": "r", "into": "a", "timeout": 0}, "must be above 0"),
        ({"from": "r", "into": "a", "timeout": "soon"}, "seconds or a duration"),
    ],
)
def test_a_malformed_decide_is_refused(decide, message):
    context = SimulationContext(sim_id="Shop")
    with pytest.raises(ValueError, match=message):
        context.task(name="t", decide=decide)


def test_a_source_nobody_added_is_refused():
    context = SimulationContext(sim_id="Shop", factor=0)
    context.add_decision("reviewer", PythonDecisions(over(1)))
    context.task(name="t", decide={"from": "reviewr", "into": "a"})(lambda i: {})
    with pytest.raises(ValueError, match="did you mean|Did you mean"):
        context.run(until=1)
    with pytest.raises(ValueError, match="already exist"):
        context.add_decision("reviewer", PythonDecisions(over(1)))
    with pytest.raises(ValueError, match="a source of decisions is"):
        context.add_decision("other", over(1))


BLUEPRINT = """\
simulation:
  sim_id: Shop
  factor: 0

decisions:
  reviewer:
    {source}

arrivals:
  orders:
    dist: constant
    value: 10
    max_events: 3
    spawn: review
    attributes:
      amount: {{gen: sequence}}

tasks:
  review:
    decide:
      from: {name}
      send: {{amount: {{gen: expr, expr: attr.amount}}}}
      into: verdict
      default: none
    service_time: 1
    payload: {{verdict: {{gen: attr, name: verdict}}}}

run:
  until: 60
"""


def written(tmp_path, source, name="reviewer"):
    (tmp_path / "reviewers.py").write_text(
        "def review(request):\n    return request['send']['amount'] > 1\n"
    )
    path = tmp_path / "shop.yaml"
    path.write_text(BLUEPRINT.format(source=source, name=name))
    return path


def test_a_blueprint_asks_a_python_function(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(tmp_path)
    source = "type: python\n    function: !python reviewers.review"
    context = SimulationContext.from_yaml(written(tmp_path, source))
    sink = Records()
    context.add_egress(sink)
    context.run()
    done = [r["value"]["verdict"] for r in sink.records if "verdict" in r["value"]]
    assert set(done) == {True, False}


@pytest.mark.parametrize(
    "source, name, message",
    [
        ("type: log\n    path: none.jsonl", "reviewer", "none.jsonl could not be read"),
        ("type: python\n    function: !python os.getcwd", "reviewr", "reviewr"),
        ("type: http", "reviewer", "http"),
        (
            "{type: kafka, bootstrap_servers: b, request_topic: a, answer_topic: a}",
            "reviewer",
            "both 'a'",
        ),
        (
            "{type: kafka, bootstrap_servers: b, request_topic: a, answer_topic: c, "
            "config: {wait_limit: 2}}",
            "reviewer",
            "is a key of the entry",
        ),
    ],
)
def test_a_wrong_entry_is_refused_at_its_line(tmp_path, source, name, message):
    with pytest.raises(ValueError, match=message) as refused:
        check(written(tmp_path, source, name))
    assert "shop.yaml:" in str(refused.value)


def test_an_answer_that_came_during_a_slow_step_is_not_late():
    async def at_once(request, answer):
        answer(request["id"], "accept")

    shop = Shop(Asked(at_once, wait_limit=0.2), orders=1)

    @shop.context.add_process
    def slow(context):
        # The model itself takes longer than the limit at the time of the request
        yield context.env.timeout(0)
        time.sleep(0.4)

    shop.context.run(until=20)
    assert shop.verdicts == ["accept"]


@pytest.mark.parametrize("send", [[], False, 0, ""])
def test_a_send_that_is_no_mapping_is_refused(send):
    given = {"from": "a", "into": "b", "send": send}
    with pytest.raises(ValueError, match="decide send is a mapping"):
        decisions.Decide.of(given)


def test_the_sinks_are_closed_when_the_end_of_the_decisions_fails(monkeypatch):
    env = DynamicRealtimeEnvironment(factor=0)
    sink = Records()
    env.setup_egress([sink])
    env.publish_event("1", {"n": 1})

    def fails():
        raise RuntimeError("no")

    env._decisions = SimpleNamespace(finish=fails, close=lambda: None)
    with pytest.raises(RuntimeError, match="no"):
        env.teardown()
    assert [r["key"] for r in sink.records] == ["1"]
