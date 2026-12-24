"""A server inside the test's process, with a client that talks to it as a caller does."""

import pytest

pytest.importorskip("nicegui")

from fastapi.testclient import TestClient  # noqa: E402

from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402

from server_caller import PACKERS, Caller  # noqa: E402


@pytest.fixture
def work_dir(tmp_path):
    return tmp_path / "desflow"


@pytest.fixture
def serving(work_dir):
    """Starts a server with these environment variables; use it in a `with`."""

    def start(**env):
        env = {"DESFLOW_WORK_DIR": str(work_dir), "DESFLOW_MAX_RUNS": "2", **env}
        app = create_app(read_settings(env))
        return TestClient(app, base_url="http://localhost")

    return start


@pytest.fixture
def api(serving):
    with serving() as client:
        yield Caller(client)


@pytest.fixture
def packers():
    return {"main.yaml": PACKERS.read_bytes()}
