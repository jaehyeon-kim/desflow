"""The web application of the environment: `uvicorn app:app --port 8000`."""

from openenv.core.env_server.http_server import create_app
from openenv.core.env_server.mcp_types import CallToolAction, CallToolObservation

from environment import DesflowEnvironment

app = create_app(
    DesflowEnvironment,
    CallToolAction,
    CallToolObservation,
    env_name="desflow_shop",
    max_concurrent_envs=4,
)
