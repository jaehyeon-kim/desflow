"""Tests an agent on the shop with one hidden fault for each seed, and prints its scores.

The agent here is a rule of a few lines, so the scores show how a test works. Put the
calls of your own agent in place of `look_after`.
"""

import asyncio
import sys

import httpx2
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

SERVER = "http://127.0.0.1:8090"
LOGIN = ("user", "password")
PACKERS = "Shop.resources.packers.current_cap"
PACKING = "Shop.service.packing.mean"


async def look_after(call, tools):
    """Looks at the shop every 15 minutes until something is wrong, mends it and answers.

    Args:
        call: Calls a tool by its name, and gives its answer.
        tools: The tools, each with its `name`, `description` and `input_schema`. A
            language model needs them to choose a call. This rule does not.
    """
    finished, total = 0, 0.0  # the orders so far, and the seconds spent packing them
    while True:
        seen = await call("advance", time="15 min")
        while "readings" not in seen:  # the simulation needs longer than a call waits
            seen = await call("advance", time="15 min")
        readings, now = seen["readings"], seen["sim_ts"]
        count = readings["tasks.pack_order.finished"]
        seconds = readings["tasks.pack_order.service_mean"] * count
        packing = (seconds - total) / max(1, count - finished)
        finished, total = count, seconds
        if readings["resources.packers.capacity"] < 3:
            await call("set_parameter", path=PACKERS, value=5)
            return await call("submit_answer", fault="fewer_packers", began_at=now)
        if packing > 60:
            await call("set_parameter", path=PACKING, value=40)
            return await call("submit_answer", fault="slow_packing", began_at=now)
        if seen["status"] == "ended":
            return await call("submit_answer", fault="none")


async def score(seed):
    """Starts a test, lets the agent work, and gives the test with its score.

    Args:
        seed: The seed, which decides the fault and its time.
    """
    async with httpx2.AsyncClient(base_url=SERVER, auth=LOGIN) as api:
        body = {"simulation": "slow-orders", "seed": seed}
        answer = await api.post("/api/v1/evaluations", json=body)
        while answer.status_code == 409:  # the server still reads the upload
            await asyncio.sleep(0.5)
            answer = await api.post("/api/v1/evaluations", json=body)
        answer.raise_for_status()
        started = answer.json()

        token = {"Authorization": f"Bearer {started['token']}"}
        async with httpx2.AsyncClient(headers=token, timeout=60) as web:
            address = SERVER + started["path"]
            async with Client(streamable_http_client(address, http_client=web)) as mcp:

                async def call(tool, **given):
                    answer = await mcp.call_tool(tool, given)
                    if answer.is_error:
                        raise RuntimeError(answer.content[0].text)
                    return answer.structured_content

                await look_after(call, (await mcp.list_tools()).tools)

        while True:
            path = f"/api/v1/evaluations/{started['evaluation_id']}"
            found = (await api.get(path)).json()
            if found["score"] is not None or found["status"] == "void":
                return found
            await asyncio.sleep(0.2)


for seed in range(1, int(sys.argv[1]) + 1):
    found = asyncio.run(score(seed))
    print(f"seed {seed}: {found['fault']}, score {found['score']}, {found['parts']}")
