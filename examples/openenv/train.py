"""Trains the agent of play.py: it learns from rewards when packing counts as slow."""

from openenv.core.mcp_client import MCPToolClient

from play import ENVIRONMENT, play

TRAINING, NEW = range(1, 9), range(101, 109)


def mean_reward(shop, seeds, slow_above):
    """The mean reward of the agent over one episode for each seed."""
    return sum(play(shop, seed, slow_above) for seed in seeds) / len(seeds)


with MCPToolClient(base_url=ENVIRONMENT).sync() as shop:
    rewards = {}
    for slow_above in (30, 45, 60, 90, 120):
        rewards[slow_above] = mean_reward(shop, TRAINING, slow_above)
        print(f"slow above {slow_above} s: mean reward {rewards[slow_above]:.2f}")
    best = max(rewards, key=rewards.get)
    print(
        f"learned: {best} s, mean reward {mean_reward(shop, NEW, best):.2f} on new seeds"
    )
