"""A shop whose order, numbers and opening hours are known, and a log of its run."""

import heapq
from dataclasses import replace
from datetime import timezone

import yaml

from desflow.mining.blueprint import simulate

# A shop open from 09:00 to 17:00 on weekdays. Gold cases are received first and get a
# call, and packing begins about two hours after the step before it
SHOP = """
simulation: {sim_id: S, factor: 0, logical_start_time: 2026-03-02T00:00:00}
resources:
  clerks: {current_cap: 0, max_cap: 3, queue: priority}
  packers: {current_cap: 2}
services:
  receive: {dist: exponential, mean: 5 min}
  check: {dist: gamma, shape: 4, scale: 100}
  credit: {dist: exponential, mean: 4 min}
  pack: {dist: lognormal, mean: 500, std: 200}
  late: {dist: exponential, mean: 2 hours}
arrivals:
  cases:
    dist: exponential
    mean: 8 min
    spawn: receive
    active: false
    off_mode: restart
    attributes: {tier: {gen: weighted, options: {gold: 1, basic: 3}}}
tasks:
  receive:
    service: receive
    resource: clerks
    priority: "0 if attr.tier == 'gold' else 1"
    attributes: [tier]
    payload: {activity: Receive, resource: clerks}
    next: both
  both:
    payload: null
    wait: {all: {check: {task: check}, credit: {task: credit}}}
    next: route
  check: {service: check, resource: clerks, payload: {activity: Check, resource: clerks}}
  credit: {service: credit, payload: {activity: Credit}}
  route:
    payload: null
    next: {when: [{condition: "attr.tier == 'gold'", task: call}], default: late}
  call: {service: credit, payload: {activity: Call}, next: late}
  late: {service: late, payload: null, next: pack}
  pack:
    service: pack
    resource: packers
    payload: {activity: Pack, resource: packers}
    next: {weights: {ship: 9, fix: 1}}
  fix: {service: credit, payload: {activity: Fix}, next: pack}
  ship: {service: credit, payload: {activity: Ship}}
run: {until: 840 hours, drain: true}
"""


def shop_steps():
    path = "S.resources.clerks.current_cap"
    for week in range(5):
        for day in range(5):
            at = (week * 7 + day) * 24
            yield {"at": f"{at + 9} hours", "path": path, "value": 3}
            yield {"at": f"{at + 17} hours", "path": path, "value": 0}
            if week < 4:
                yield {"at": f"{at + 9} hours", "activate": "cases"}
                yield {"at": f"{at + 17} hours", "deactivate": "cases"}


def with_workers(log, units):
    """The log with a worker for each unit of a pool, who does one activity at a time."""
    free = {pool: [(0.0, n) for n in range(count)] for pool, count in units.items()}
    found = []
    for each in log.activities:
        if each.resource is not None:
            _, worker = heapq.heappop(free[each.resource])
            heapq.heappush(free[each.resource], (each.end, worker))
            each = replace(each, resource=f"{each.resource}-{worker}")
        found.append(each)
    return replace(log, activities=tuple(found))


def shop_log():
    """Four weeks of the shop, in which each worker has a name."""
    model = {**yaml.safe_load(SHOP), "scenario": list(shop_steps())}
    log = simulate(yaml.safe_dump(model), timezone.utc, seed=7)
    assert not log.left_out
    return with_workers(log, {"clerks": 3, "packers": 2})
