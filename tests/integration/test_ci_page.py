"""The Test on Every Code Change page, as its workflow runs it: the shop writes to Kafka, and the
test of the page passes."""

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


@pytest.mark.parametrize(
    "command",
    [
        (DESFLOW, "run", "orders.yaml"),
        (sys.executable, "orders.py"),
        (sys.executable, "orders_low_level.py"),
    ],
    ids=["yaml", "builder", "low-level"],
)
def test_the_records_of_the_page_reach_kafka_once(kafka_container, tmp_path, command):
    for name in (command[-1], "test_orders.py"):
        shutil.copy(SNIPPETS / name, tmp_path)
    env = {**os.environ, "KAFKA_BOOTSTRAP_SERVERS": kafka_container}
    _run(tmp_path, env, *command)
    output = _run(tmp_path, env, sys.executable, "-m", "pytest", "test_orders.py", "-q")
    assert "1 passed" in output
