"""The Run Tests in CI page, as its workflow runs it: the shop writes to Kafka, and the
two tests of the page pass."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.services]
DESFLOW = shutil.which("desflow", path=str(Path(sys.executable).parent)) or "desflow"
SNIPPETS = Path(__file__).resolve().parents[2] / "docs" / "snippets" / "ci"


def _run(folder, env, *command):
    done = subprocess.run(
        list(command),
        cwd=folder,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
        timeout=120,
    )
    assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
    return done.stdout


def test_the_records_of_the_page_reach_kafka_once(kafka_container, tmp_path):
    for name in ("orders.yaml", "test_orders.py"):
        shutil.copy(SNIPPETS / name, tmp_path)
    env = {**os.environ, "KAFKA_BOOTSTRAP_SERVERS": kafka_container}
    _run(tmp_path, env, DESFLOW, "run", "orders.yaml")
    _run(
        tmp_path, env, sys.executable, "test_orders.py"
    )  # saves the records of this run
    output = _run(tmp_path, env, sys.executable, "-m", "pytest", "test_orders.py", "-q")
    assert "2 passed" in output
