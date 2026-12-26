"""Test a Data Pipeline: the pipeline as a test, with an empty folder for every run.

Save it beside faults.yaml and faulty_records_pipeline.py.
Run it with: pytest test_faulty_records.py
"""

from pathlib import Path

import pytest
from faulty_records_pipeline import compare, count_better, count_first, read

from desflow import SimulationContext

HERE = Path(__file__).parent


@pytest.fixture
def records(tmp_path, monkeypatch):
    """Makes the records in a new folder, which pytest removes later."""
    monkeypatch.chdir(tmp_path)
    SimulationContext.from_yaml(HERE / "faults.yaml").run()


def test_the_pipeline_copes_with_the_faults(records):
    truth = count_first(read("sent_*.jsonl"))
    result = compare(count_better(read("received_*.jsonl")), truth)
    assert result["missing"] <= 22  # 21 orders are lost, and one has a wrong clock
    assert result["extra"] <= 1
