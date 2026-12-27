"""A repair desk whose payloads are known, and a log of its run."""

from datetime import timezone

from desflow.blueprint.loader import read_plain
from desflow.mining.blueprint import simulate, to_yaml

# One field of every kind. The city decides the postcode, the tier the amount, an
# inspection whether the item is repaired, and the amount who approves
CLINIC = """
simulation: {sim_id: C, factor: 0, logical_start_time: 2026-03-02T00:00:00}
services:
  short: {dist: exponential, mean: 5 min}
arrivals:
  cases:
    dist: exponential
    mean: 10 min
    spawn: register
    vars:
      tier: {gen: weighted, options: {gold: 1, basic: 3}}
      city: {gen: weighted, options: {Leeds: 5, York: 3, Hull: 2}}
    attributes:
      tier: {gen: var, name: tier}
      state: new
      worker: {gen: weighted, options: {Ann Lee: 2, Bob Ray: 1}}
      address:
        city: {gen: var, name: city}
        postcode:
          gen: switch
          on: {gen: var, name: city}
          cases:
            Leeds: {gen: weighted, options: {LS1: 1, LS2: 1}}
            York: YO1
            Hull: {gen: weighted, options: {HU1: 1, HU2: 3}}
      result: null
      amount: null
tasks:
  register:
    service: short
    attributes: [tier, state, worker, address]
    vars:
      amount:
        gen: switch
        on: {gen: attr, name: tier}
        cases: {gold: {gen: sample, dist: gamma, shape: 9, scale: 100, decimals: 2}}
        default: {gen: sample, dist: gamma, shape: 4, scale: 100, decimals: 2}
      quantity: {gen: integer, bounds: [1, 40]}
      price: {gen: uniform, low: 1, high: 90, decimals: 2}
    payload:
      activity: Register
      order: {gen: sequence, start: 1, format: "ORD-{:06d}"}
      token: {gen: uuid}
      email: {gen: fake, method: email}
      note: {gen: fake, method: sentence}
      channel: web
      urgent: {gen: boolean, p: 0.2}
      amount: {gen: var, name: amount}
      quantity: {gen: var, name: quantity}
      price: {gen: var, name: price}
      total: {gen: expr, expr: quantity * price, decimals: 2}
      discount: {gen: uniform, low: 0, high: 1, decimals: 3, omit_rate: 0.3}
      comment: {gen: literal, value: ok, null_rate: 0.4}
      due: {gen: now, offset: {gen: uniform, low: 86400, high: 172800}}
      made: {gen: format_time, format: epoch_ms}
      items:
        gen: repeat
        times: {gen: weighted, options: {1: 2, 2: 1, 3: 1}}
        value: {sku: {gen: fake, method: bothify, args: ["SK-####"]}, count: {gen: integer, bounds: [1, 3]}}
    set: {amount: {gen: var, name: amount}}
    next: inspect
  inspect:
    service: short
    attributes: [tier, state]
    vars: {result: {gen: weighted, options: {fail: 3, pass: 7}}}
    payload:
      activity: Inspect
      result: {gen: var, name: result}
      ref: {gen: lookup, task: register, path: order}
    set: {result: {gen: var, name: result}}
    next: {when: [{condition: "attr.result == 'fail'", task: repair}], default: choose}
  repair:
    service: short
    vars: {state: repaired}
    payload: {activity: Repair, state: {gen: var, name: state}, tier: {gen: attr, name: tier}}
    set: {state: {gen: var, name: state}}
    next: inspect
  choose:
    payload: null
    next: {when: [{condition: "attr.amount > 600", task: approve}], default: ship}
  approve: {service: short, attributes: [state], payload: {activity: Approve}, next: ship}
  ship: {service: short, attributes: [tier, state, worker], payload: {activity: Ship}}
run: {until: 170 hours, drain: true}
"""


def clinic_log(seed=11, **sections):
    """About a thousand cases of the desk."""
    return simulate(to_yaml({**read_plain(CLINIC), **sections}), timezone.utc, seed)
