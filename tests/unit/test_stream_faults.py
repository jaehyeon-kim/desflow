"""A message that a model cannot use, and a stream in a model that cannot take messages."""

import pytest
from test_stream_arrivals import Shop

from desflow.cli.check import check_file
from desflow.values.models import Attr, Call

MODEL = """
simulation: {{sim_id: Shop, factor: {factor}}}
arrivals: {{orders: {{spawn: pack, stream: {{fields: [id]}}}}}}
tasks: {{pack: {{service_time: 1, payload: {{id: {{gen: attr, name: id}}}}}}}}
ingress:
  - {{type: Kafka, arrival: orders, config: {{topic: t, bootstrap_servers: b}}}}
"""


def test_a_message_without_a_field_that_a_function_reads_is_skipped(caplog):
    prices = {"tea": 3, "milk": 2}
    price = Call(
        gen="call",
        function=lambda *_, name: prices[name],
        kwargs={"name": Attr(gen="attr", name="name")},
    )
    shop = Shop(
        {"name": "tea", "id": 1},
        {"name": "sand", "id": 2},
        {"name": "milk", "id": 3},
        attributes={"price": price},
    )
    shop.run()
    assert shop.ids == [1, 3]
    assert [attributes["price"] for _, attributes, _ in shop.seen] == [3, 2]
    assert "of an error: 'sand'" in caplog.text


def test_a_check_refuses_a_stream_in_a_run_without_real_time(tmp_path):
    file = tmp_path / "shop.yaml"
    file.write_text(MODEL.format(factor=0))
    found = check_file(file)
    assert found.context is None
    assert found.problem.startswith(f"{file}: ") and "orders" in found.problem


@pytest.mark.parametrize("factor", [1, 0.01])
def test_a_check_accepts_a_stream_in_a_paced_run(tmp_path, factor):
    file = tmp_path / "shop.yaml"
    file.write_text(MODEL.format(factor=factor))
    found = check_file(file)
    assert found.problem is None and found.context.sim_id == "Shop"
