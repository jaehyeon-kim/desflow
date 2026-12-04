"""YAML blueprints: an invalid distribution parameter is reported with its file and line."""

import textwrap

import pytest

from desflow import SimulationContext
from desflow.blueprint import BlueprintError

BLUEPRINT = """\
simulation:
  sim_id: Shop
  factor: 0
resources:
  packers: {current_cap: 2, max_cap: 5}
services:
  packing: {dist: normal, mean: 3.0, std: -0.5}
run:
  until: 30
"""


def test_invalid_service_parameter_names_the_line(tmp_path):
    path = tmp_path / "blueprint.yaml"
    path.write_text(textwrap.dedent(BLUEPRINT), encoding="utf-8")

    with pytest.raises(BlueprintError) as error:
        SimulationContext.from_yaml(path)

    message = str(error.value)
    assert message.startswith(f"{path}:7:"), message
    assert "std" in message


ARRIVAL_BLUEPRINT = """\
simulation:
  sim_id: Shop
  factor: 0
resources:
  packers: {current_cap: 2, max_cap: 5}
arrivals:
  parts: {dist: exponential, rate: -1}
run:
  until: 30
"""


def test_invalid_arrival_parameter_names_the_line(tmp_path):
    path = tmp_path / "blueprint.yaml"
    path.write_text(ARRIVAL_BLUEPRINT, encoding="utf-8")

    with pytest.raises(BlueprintError) as error:
        SimulationContext.from_yaml(path)

    message = str(error.value)
    assert message.startswith(f"{path}:7:"), message
    assert "rate" in message


CONSTANT_BLUEPRINT = """\
simulation:
  sim_id: Shop
  factor: 0
resources:
  packers: {current_cap: 2, max_cap: 5}
services:
  setup: {dist: constant, value: 1.5}
arrivals:
  parts: {dist: constant, value: -1}
run:
  until: 30
"""


def test_constant_in_yaml_is_checked_with_its_line(tmp_path):
    path = tmp_path / "blueprint.yaml"
    path.write_text(CONSTANT_BLUEPRINT, encoding="utf-8")
    with pytest.raises(BlueprintError) as error:
        SimulationContext.from_yaml(path)
    message = str(error.value)
    assert message.startswith(f"{path}:9:"), message
    assert "constant value" in message


def test_constant_service_in_yaml_runs(tmp_path):
    path = tmp_path / "blueprint.yaml"
    path.write_text(
        CONSTANT_BLUEPRINT.replace(
            "{dist: constant, value: -1}", "{dist: constant, value: 2.0}"
        ),
        encoding="utf-8",
    )
    app = SimulationContext.from_yaml(path)
    assert app.compile_parameters().service["setup"].value == 1.5


def _mean_or_rate(gap: str) -> str:
    """A shop whose orders, packing and a sampled weight are all exponential, each
    given by `gap`: a `rate` or the `mean` that stands in for it."""
    return f"""\
simulation: {{sim_id: Shop, factor: 0, random_seed: 4}}
resources: {{packers: {{current_cap: 1}}}}
services:
  packing: {{dist: exponential, {gap}}}
arrivals:
  orders: {{dist: exponential, {gap}, spawn: pack}}
tasks:
  pack:
    resource: packers
    service: packing
    payload:
      weight: {{gen: sample, dist: exponential, {gap}, decimals: 3}}
  wrap:
    service_time: {{gen: sample, dist: exponential, {gap}}}
    payload: {{wrapped: true}}
run: {{until: 2 hours}}
"""


@pytest.mark.parametrize("mean", ["mean: 360", "mean: 6 minutes"])
def test_an_exponential_mean_draws_as_the_equal_rate(tmp_path, mean):
    """A `mean`, as seconds or a duration, is 1 / `rate` in an arrival, a service, a
    `sample` and a `service_time`, and gives the records of `rate: 1 / 360`."""
    from tests.conformance.harness import run_yaml_text

    def records(gap):
        text = _mean_or_rate(gap).replace("  pack:\n", "  pack:\n    next: wrap\n", 1)
        outcome = run_yaml_text(tmp_path, text, {})
        return [
            (r["sim_ts"], r["key"], r["task"], r["value"])
            for r in outcome.records
            if r["stream_type"] == "event"
        ]

    by_mean = records(mean)
    assert len(by_mean) > 20
    assert by_mean == records(f"rate: {1 / 360!r}")


def test_an_exponential_mean_keeps_the_rate_path(tmp_path):
    path = tmp_path / "m.yaml"
    path.write_text(_mean_or_rate("mean: 6 minutes"), encoding="utf-8")
    app = SimulationContext.from_yaml(path)
    app.run(until=1)
    registry = app.env.registry
    assert not [path for path in registry.paths() if path.endswith(".mean")]
    assert registry.get("Shop.arrival.orders.rate").value == pytest.approx(1 / 360)
    assert registry.get("Shop.service.packing.rate").value == pytest.approx(1 / 360)


@pytest.mark.parametrize(
    "gap, line, message",
    [
        ("rate: 1, mean: 2", 4, "exponential takes rate or mean, not both"),
        ("mean: 0", 4, "exponential mean must be greater than 0, got 0"),
        ("std: 1", 4, "exponential does not take std"),
    ],
)
def test_an_exponential_takes_one_of_rate_and_mean(tmp_path, gap, line, message):
    path = tmp_path / "m.yaml"
    path.write_text(_mean_or_rate(gap), encoding="utf-8")
    with pytest.raises(BlueprintError) as error:
        SimulationContext.from_yaml(path)
    assert str(error.value).startswith(f"{path}:{line}:"), str(error.value)
    assert message in str(error.value)


def test_an_exponential_with_neither_names_both():
    from desflow.models.params import DistributionConfig

    with pytest.raises(
        ValueError, match="exponential needs rate, in events per second, or mean"
    ):
        DistributionConfig(dist="exponential")
