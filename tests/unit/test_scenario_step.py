"""A scenario step written with the class `Step`."""

import pytest
from pydantic import ValidationError

from desflow import (
    DynamicRealtimeEnvironment,
    SimParameter,
    SimulationContext,
    Step,
    run_scenario,
)
from desflow.builder.scenario import check_step

PRICES = "Shop.variables.prices"


@pytest.mark.parametrize(
    "step, mapping",
    [
        (Step(at="1 min", path=PRICES, value=3), dict(at=60, path=PRICES, value=3)),
        (
            Step(at=5, path=PRICES, key="small"),
            dict(at=5, path=PRICES, key="small", value=None),
        ),
        (Step(at=5, record={"a": 1}, path=None), dict(at=5, record={"a": 1})),
        (
            Step(daily="08:00", days="mon-tue", activate="orders"),
            dict(daily="08:00", days="mon-tue", activate="orders"),
        ),
    ],
)
def test_a_step_is_read_as_its_mapping(step, mapping):
    assert check_step(step) == check_step(mapping)


def test_a_step_refuses_an_unknown_name_and_a_value_without_a_path():
    with pytest.raises(ValidationError):
        Step(at=5, pth=PRICES)
    with pytest.raises(ValueError, match="path and value go together"):
        check_step(Step(at=5, value=3))


def test_both_python_forms_take_steps():
    steps = [Step(at=5, path=PRICES, value=3, key="small")]
    app = SimulationContext(sim_id="Shop", factor=0).add_variable("prices", {})
    app.add_scenario(steps).run(until=10)
    assert app.env.registry.get(PRICES).value == {"small": 3}

    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(
        SimParameter(sim_id="Shop", variables={"prices": {}})
    )
    env.process(run_scenario(env, steps, until=10))
    env.run(until=10)
    assert env.registry.get(PRICES).value == {"small": 3}
    env.teardown()
