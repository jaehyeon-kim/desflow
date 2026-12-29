"""An agent that looks for the hidden fault of a shop, and one episode of it, step by step.

`python play.py 3` plays the episode with seed 3, with the environment that app.py serves.
"""

import sys

from openenv.core.env_server.mcp_types import CallToolAction
from openenv.core.mcp_client import MCPToolClient

ENVIRONMENT = "http://127.0.0.1:8000"
PACKERS = "Shop.resources.packers.current_cap"
PACKING = "Shop.service.packing.mean"


def play(shop, seed, slow_above=60, show=False):
    """Plays one episode, and gives its reward.

    Args:
        shop: The client of the environment.
        seed: The seed, which decides the fault and when it begins.
        slow_above: The seconds for an order above which the agent calls packing slow.
        show: Whether to print each step.
    """

    def step(tool, **given):
        found = shop.step(CallToolAction(tool_name=tool, arguments=given))
        said = found.observation.result["structured_content"]
        if show:
            print(f"{tool} {given}")
            if tool == "advance" and "readings" in said:
                now = said["readings"]
                print(
                    f"    packers: {now['resources.packers.capacity']:.0f}, "
                    f"mean wait: {now['tasks.pack_order.wait_mean']:.0f} s"
                )
            print(f"    reward: {found.reward}, end: {found.done}")
        return found, said

    # --8<-- [start:agent]
    shop.reset(seed=seed)
    orders, total = 0, 0.0  # the orders so far, and the seconds spent packing them
    while True:
        _, said = step("advance", time="15 min")
        if "readings" not in said:  # the simulation needs longer than a call waits
            continue
        readings, now = said["readings"], said["sim_ts"]
        count = readings["tasks.pack_order.finished"]
        seconds = readings["tasks.pack_order.service_mean"] * count
        packing = (seconds - total) / max(1, count - orders)
        orders, total = count, seconds
        if readings["resources.packers.capacity"] < 3:
            step("set_parameter", path=PACKERS, value=5)
            answer = {"fault": "fewer_packers", "began_at": now}
        elif packing > slow_above:
            step("set_parameter", path=PACKING, value=40)
            answer = {"fault": "slow_packing", "began_at": now}
        elif said["status"] == "ended":
            answer = {"fault": "none"}
        else:
            continue
        last, _ = step("submit_answer", **answer)
        return last.reward
    # --8<-- [end:agent]


if __name__ == "__main__":
    with MCPToolClient(base_url=ENVIRONMENT).sync() as shop:
        play(shop, seed=int(sys.argv[1]), show=True)
