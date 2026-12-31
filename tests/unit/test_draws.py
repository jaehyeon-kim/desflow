"""Numbers drawn in blocks are those of single draws, and a generator that somebody else
reads goes on where single draws would have left it."""

import random
from operator import length_hint
from typing import Any, Dict, List

import numpy as np
import pytest

from desflow import SimulationContext
from desflow.core.draws import Gaps, Integers, Numbers
from desflow.core.sampler import Sampler
from desflow.models.distributions import DISTRIBUTIONS
from desflow.models.params import DistributionConfig
from desflow.values.models import Integer, Lookup, Normal, OneOf, Sample
from desflow.values.runtime import ValueRuntime

COUNTS = [
    1, 2, 3, 7, 10, 1000, 10**6, 2**31 - 1, 2**31 + 7, 3 * 2**30, 2**32 - 1, 2**32,
    2**32 + 1, 2**40, 2**63 - 1, 2**63, 2**64 - 1, 2**64,
]  # fmt: skip


def generators(seed):
    pair = np.random.default_rng(seed), np.random.default_rng(seed)
    if seed % 2:
        # Half of a 64-bit word waits in the generator
        assert pair[0].integers(9) == pair[1].integers(9)
    return pair


def single(rng, count):
    """One draw as desflow 1.12 made it, over the lowest int64 where count needs it."""
    low = 0 if count < 2**63 else -(2**63)
    return int(rng.integers(low, low + count)) - low


@pytest.mark.parametrize("seed", range(40))
def test_whole_numbers_in_blocks_are_those_of_single_draws(seed):
    one, blocks = generators(seed)
    order = random.Random(seed)
    few = COUNTS if seed % 4 else COUNTS[:12]
    counts = [order.choice(few) for _ in range(900)]
    below = Integers(blocks).below
    assert [below(n) for n in counts] == [single(one, n) for n in counts]


@pytest.mark.parametrize("used", [0, 1, 2, 15, 16, 17, 48, 49, 300])
@pytest.mark.parametrize("kind", [Integers, Gaps])
def test_the_generator_goes_on_behind_the_last_number_used(used, kind):
    one, other = generators(used)
    block = kind(other)

    def draw():
        if kind is Integers:
            return block.below(1000), int(one.integers(1000))
        unit = next(block.ahead, None)
        return block.more() if unit is None else unit, one.standard_exponential()

    for for_good in (False, True):
        for _ in range(used):
            ours, theirs = draw()
            assert ours == theirs
        block.end(for_good)
        assert one.bit_generator.state == other.bit_generator.state
        assert one.random() == other.random()
    # From here each number is drawn alone, so both may be read in turn
    for _ in range(3):
        ours, theirs = draw()
        assert ours == theirs and one.random() == other.random()


def test_a_block_refuses_the_counts_that_numpy_refuses():
    for count in (0, -1):
        with pytest.raises(ValueError):
            Integers(np.random.default_rng(1)).below(count)


def orders(**changes):
    config = DistributionConfig(dist="exponential", rate=2)
    config.stream = "arrival.orders"
    for name, value in changes.items():
        setattr(config, name, value)
    return config


def test_the_gaps_follow_a_rate_a_family_and_a_factor_that_change():
    sampler, rng = Sampler(seed=5), Sampler(seed=5).generator("arrival.orders")
    for _ in range(3):
        for rate in (2, 0.95, 7):
            drawn = [sampler.sample(orders(rate=rate)) for _ in range(20)]
            assert drawn == [rng.exponential(1.0 / rate) for _ in range(20)]
        normal = orders(dist="normal", rate=None, mean=9.0, std=1.0)
        assert sampler.sample(normal) == rng.normal(9.0, 1.0)
        assert sampler.sample(orders(factor=3.0)) == rng.exponential(0.5) * 3.0


def test_a_program_that_reads_the_sequence_of_an_arrival_gets_its_next_numbers():
    sampler, rng = Sampler(seed=5), Sampler(seed=5).generator("arrival.orders")
    for _ in range(30):
        assert sampler.sample(orders()) == rng.exponential(0.5)
    held = sampler.generator("arrival.orders")
    for _ in range(30):
        assert held.random() == rng.random()
        assert sampler.sample(orders()) == rng.exponential(0.5)
    assert sampler.streams == ["arrival.orders"]


@pytest.mark.parametrize(
    "node",
    [
        Integer(gen="integer", bounds=[3, 90]),
        Integer(gen="integer", bounds=[-(2**63), 2**63 - 1]),
        Integer(gen="integer", bounds=[4, 4]),
        OneOf(gen="one_of", choices=["a", "b", "c"]),
        OneOf(gen="one_of", choices=[["a"], ["b"], ["c"]]),
        Normal(gen="normal", mean=5, std=2),
        Sample(gen="sample", dist="gamma", shape=2, scale=3),
    ],
    ids=str,
)
def test_two_generators_of_one_place_and_a_reader_share_the_sequence(node):
    """A template that a function makes anew at each call has the same place each time."""

    def runtime():
        context = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
        context.start(until=1)
        assert isinstance(context.values, ValueRuntime)
        return context.values

    blocks, alone = runtime(), runtime()
    alone.rng(node)  # from now on each number is drawn alone
    twin = node.model_copy()
    twin._path = node._path

    def read(run):
        got = [run.reader({"x": each})(None)["x"] for each in (node, twin) * 40]
        return got + [run.rng(node).random()] + [run.reader(twin)(None)]

    assert read(blocks) == read(alone)


def test_a_lookup_reads_the_sequence_in_blocks():
    context = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
    context.start(until=1)
    node = Lookup(gen="lookup", task="make", latest_by="who")
    first = context.values._below(node)
    assert context.values._below(node) == first


# Several parameters of every family: usual ones, and ones that take another way in NumPy
FAMILIES: Dict[str, List[Dict[str, Any]]] = {
    "exponential": [{"rate": 2}, {"rate": 0.001}],
    "normal": [{"mean": 5, "std": 1.7}, {"mean": -3.3, "std": 1e6}, {"mean": 4, "std": 0}],
    "lognormal": [{"mean": 5, "std": 1.7}, {"mean": 0.1, "std": 9}, {"mean": 4, "std": 0}],
    "truncated_normal": [{"mean": 5, "std": 1.7, "low": 1}, {"mean": 1, "std": 1, "low": 3}],
    "poisson": [{"mean": 0}, {"mean": 4.2}, {"mean": 9.99}, {"mean": 10}, {"mean": 1e9}],
    "geometric": [{"p": 0.9}, {"p": 0.34}, {"p": 0.33}, {"p": 1e-9}, {"p": 1}],
    "uniform": [{"low": 1.1, "high": 2.7}, {"low": 0, "high": 1e9}],
    "triangular": [{"low": 1, "mode": 1.3, "high": 7}, {"low": 1, "mode": 1, "high": 2}],
    "gamma": [{"shape": 2.3, "scale": 1.7}, {"shape": 0.4, "scale": 3}, {"shape": 1, "scale": 3}],
    "weibull": [{"shape": 1.5, "scale": 2.7}, {"shape": 0.3, "scale": 10**20}],
    "empirical": [
        {"values": [1, 2.5, 7]},
        {"values": [4]},
        {"values": [1, 2.5, 7], "weights": [1, 0, 2.2]},
        {"edges": [1, 2.2, 7], "counts": [3, 4]},
    ],
}  # fmt: skip
CASES = [(name, given) for name, rows in FAMILIES.items() for given in rows]


def test_every_family_that_draws_is_compared():
    assert set(FAMILIES) == {name for name, one in DISTRIBUTIONS.items() if one.random}
    alone = {name for name, one in DISTRIBUTIONS.items() if one.block is None}
    assert alone == {"constant", "truncated_normal"}


@pytest.mark.parametrize("seed", [0, 1, 2, 3])
@pytest.mark.parametrize("name, given", CASES, ids=str)
def test_the_numbers_of_a_family_in_blocks_are_those_of_single_draws(name, given, seed):
    one, blocks = generators(seed)
    family, config = DISTRIBUTIONS[name], DistributionConfig(dist=name, **given)
    numbers = Numbers(blocks)
    for used in (900, 17, 300):
        ours = [numbers.next(family, config) for _ in range(used)]
        theirs = [family.draw(config, one) for _ in range(used)]
        assert ours == theirs and [*map(type, ours)] == [*map(type, theirs)]
        numbers.end(for_good=False)
        assert one.bit_generator.state["state"] == blocks.bit_generator.state["state"]
        assert one.integers(9) == blocks.integers(9)


def test_a_family_is_drawn_in_blocks():
    """The other tests compare two ways, so they need to know that there are two."""
    family = DISTRIBUTIONS["normal"]
    config = DistributionConfig(dist="normal", mean=5, std=2)
    rng = np.random.default_rng(1)
    numbers = Numbers(rng)
    for _ in range(17):
        numbers.next(family, config)
    before = rng.bit_generator.state
    numbers.next(family, config)
    assert rng.bit_generator.state == before
    # Parameters that change at each draw take no block
    for mean in range(40):
        config.mean = mean
        numbers.next(family, config)
        assert next(numbers.ahead, None) is None


def test_the_numbers_follow_parameters_a_family_and_a_factor_that_change():
    sampler, rng = Sampler(seed=5), Sampler(seed=5).generator("arrival.orders")
    first = orders(dist="normal", rate=None, mean=90.0, std=1.0)
    for _ in range(3):
        for mean in (90.0, 80.0, 70.0):
            first.mean = mean  # in place, as a live update does
            drawn = [sampler.sample(first) for _ in range(40)]
            assert drawn == [rng.normal(mean, 1.0) for _ in range(40)]
        drawn = [sampler.sample(orders()) for _ in range(40)]
        assert drawn == [rng.exponential(0.5) for _ in range(40)]
        first.factor = 3.0
        assert sampler.sample(first) == rng.normal(70.0, 1.0) * 3.0
        first.factor = 1.0
    held = sampler.generator("arrival.orders")
    for _ in range(30):
        assert held.random() == rng.random()
        assert sampler.sample(first) == rng.normal(70.0, 1.0)


def test_two_kinds_of_numbers_of_one_place_are_drawn_alone():
    def runtime():
        context = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
        context.start(until=1)
        return context.values

    normal = Normal(gen="normal", mean=5, std=2)
    whole = Integer(gen="integer", bounds=[3, 90])
    whole._path = normal._path
    run, rng = runtime(), runtime().rng(normal)
    read, count = run.reader({"x": normal}), None
    for _ in range(40):
        assert read(None)["x"] == rng.normal(5, 2)
    count = run.reader({"x": whole})
    for _ in range(40):
        assert count(None)["x"] == 3 + int(rng.integers(88))
        assert read(None)["x"] == rng.normal(5, 2)


def value_runtime(**services):
    context = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
    for name, config in services.items():
        context.add_service(name, config)
    context.start(until=1)
    assert isinstance(context.values, ValueRuntime)
    return context.values


NORMAL = Normal(gen="normal", mean=5, std=2)
WHOLE = Integer(gen="integer", bounds=[3, 90])
GAMMA = Sample(gen="sample", dist="gamma", shape=2, scale=3)
KINDS = [
    (NORMAL, lambda rng: rng.normal(5, 2)),
    (WHOLE, lambda rng: 3 + int(rng.integers(88))),
    (GAMMA, lambda rng: rng.gamma(2, 3)),
]


def waiting(run, node):
    """How many numbers of a generator are drawn and not used yet."""
    return length_hint(run._ahead[run._template_numbers.place(node._path)].ahead)


@pytest.mark.parametrize("node, alone", KINDS, ids=["normal", "integer", "gamma"])
def test_the_first_reader_of_a_value_gets_a_block_and_a_direct_reader_ends_it(
    node, alone
):
    run, rng = value_runtime(), value_runtime().rng(node)
    read = run.reader({"x": node})
    assert [read(None)["x"] for _ in range(20)] == [alone(rng) for _ in range(20)]
    assert waiting(run, node) > 0
    held = run.rng(node)
    assert waiting(run, node) == 0
    for _ in range(40):
        assert held.random() == rng.random()
        assert read(None)["x"] == alone(rng)
    assert waiting(run, node) == 0


@pytest.mark.parametrize("first, second", [(0, 1), (1, 0), (1, 2), (2, 1)])
def test_a_second_kind_of_numbers_ends_the_block_of_the_first(first, second):
    (one, alone_one), (two, alone_two) = KINDS[first], KINDS[second]
    two = two.model_copy()
    two._path = one._path
    run, rng = value_runtime(), value_runtime().rng(one)
    read_one = run.reader({"x": one})
    assert [read_one(None)["x"] for _ in range(20)] == [
        alone_one(rng) for _ in range(20)
    ]
    assert waiting(run, one) > 0
    read_two = run.reader({"x": two})
    for _ in range(40):
        assert read_two(None)["x"] == alone_two(rng)
        assert read_one(None)["x"] == alone_one(rng)
    assert waiting(run, one) == 0


def test_a_value_of_a_service_follows_its_changes_and_an_incident():
    config = DistributionConfig(dist="normal", mean=90, std=1)
    node = Sample(gen="sample", service="packing")
    run, rng = value_runtime(packing=config), value_runtime().rng(node)
    read = run.reader({"x": node})
    live = run.env.registry.get_config("Shop.service.packing")
    blocks = 0
    for mean in (90.0, 80.0, 70.0):
        live.mean = mean  # in place, as a live update does
        for factor in (1.0, 3.0, 1.0):
            live.factor = factor
            for _ in range(25):
                assert read(None)["x"] == rng.normal(mean, 1) * factor
            blocks += waiting(run, node) > 0
    assert blocks == 9
    for mean in range(50, 90):  # another mean at each draw
        live.mean = mean
        assert read(None)["x"] == rng.normal(mean, 1)
        assert waiting(run, node) == 0
