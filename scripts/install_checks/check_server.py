"""Runs a simulation on the server the `server` extra exists to enable, installed alone."""

import asyncio
import tempfile

from desflow.server import services, views
from desflow.server.app import create_app
from desflow.server.config import read_settings
from desflow.server.schemas import RunRequest
from desflow.server.ui import add_ui

MODEL = b"simulation: {sim_id: Small, factor: 0}\nresources: {desk: {current_cap: 1}}\n"


async def main(work_dir: str) -> None:
    app = create_app(read_settings({"DESFLOW_WORK_DIR": work_dir}))
    add_ui(app)
    async with app.router.lifespan_context(app), asyncio.timeout(60):
        server = app.state.server
        await services.upload_simulation(server, "small", {"main.yaml": MODEL})
        while (await views.get_simulation(server, "small")).parse_status == "pending":
            await asyncio.sleep(0.1)
        request = RunRequest(simulation="small", until=10)
        started, _ = await services.start_run(server, request, "api")
        run = await views.get_run(server, started.run_id)
        while run.ended_at is None:
            await asyncio.sleep(0.1)
            run = await views.get_run(server, started.run_id)
        assert run.status == "finished", run.error


# A run's process imports this file again, and must not start a server
if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        asyncio.run(main(folder))
