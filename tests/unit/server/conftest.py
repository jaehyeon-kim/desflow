"""A server inside the test's process, with a client that talks to it as a caller does."""

import pytest

pytest.importorskip("nicegui")

from fastapi.testclient import TestClient  # noqa: E402

from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402

from server_caller import PACKERS, Caller  # noqa: E402
from server_databases import new_database  # noqa: E402


@pytest.fixture
def work_dir(tmp_path):
    return tmp_path / "desflow"


@pytest.fixture
def database_url(work_dir):
    """The database of the test's servers."""
    with new_database(work_dir / "desflow.db") as url:
        yield url


@pytest.fixture
def server_env(work_dir, database_url):
    return {
        "DESFLOW_WORK_DIR": str(work_dir),
        "DESFLOW_DATABASE_URL": database_url,
        "DESFLOW_MAX_RUNS": "2",
    }


@pytest.fixture
def serving(server_env):
    """Starts a server with these environment variables; use it in a `with`."""

    def start(**env):
        app = create_app(read_settings({**server_env, **env}))
        return TestClient(app, base_url="http://localhost")

    return start


@pytest.fixture
def api(serving):
    with serving() as client:
        yield Caller(client)


@pytest.fixture
def packers():
    return {"main.yaml": PACKERS.encode()}
