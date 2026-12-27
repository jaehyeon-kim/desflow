# wave

`wave`: a value that rises and falls with the simulation clock, such as a daily demand: `base + amplitude * sin(2 * pi * t / period)`. It is `base` at time 0, highest after a quarter of the `period` and lowest after three quarters. `period` is seconds or a duration such as `1 day`.

Use it for a value that follows the time of day or another cycle, such as demand or temperature.

## Keys

| Key         | Type    | Default  |
| ----------- | ------- | -------- |
| `gen`       | `wave`  | required |
| `base`      | Value   | required |
| `amplitude` | Value   | required |
| `period`    | Value   | required |
| `decimals`  | integer | none     |

A `Value` is a constant or a generator, as [What a Generator Is](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is) explains. Every kind also accepts `null_rate`, `unique`, `omit_rate` and `omit_when`, which [Generators](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts) describes.

## Example

`demand` starts at 100 and changes by up to 20 either way in a cycle of 4 minutes, so it is highest at 60 seconds and lowest at 180 seconds. An order starts every 60 seconds for 200 seconds, with the seed 42, so three orders start.

```yaml
# Wave: a value that rises and falls with the simulation clock.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/wave.yaml

simulation:
  sim_id: Gen
  factor: 0
  random_seed: 42
  logical_start_time: 2026-01-01T00:00:00

egress:
  - {type: Console}

arrivals:
  orders: {dist: constant, value: 60, spawn: order}

tasks:
  order:
    payload:
      demand: {gen: wave, base: 100, amplitude: 20, period: 4 minutes, decimals: 1}

run: {until: 200}
```

It prints these records:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'demand': 120.0}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'demand': 100.0}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'demand': 80.0}}
```

## JSON Schema

The schema of `Wave`, from `desflow schema`.

```json
{
  "additionalProperties": false,
  "description": "`wave`: a value that rises and falls with the simulation clock, such as a daily\ndemand: `base + amplitude * sin(2 * pi * t / period)`. It is `base` at time 0,\nhighest after a quarter of the `period` and lowest after three quarters. `period` is\nseconds or a duration such as `1 day`.",
  "properties": {
    "null_rate": {
      "anyOf": [
        {
          "maximum": 1,
          "minimum": 0,
          "type": "number"
        },
        {
          "type": "null"
        },
        {
          "$ref": "#/$defs/NonNegativeNumberText"
        },
        {
          "$ref": "#/$defs/Placeholder"
        }
      ],
      "default": null
    },
    "unique": {
      "default": false,
      "description": "Gives each value once. A value built only from a task's vars, such as a format or an expr with no generator that draws, draws the vars again and makes the whole payload again until the value is new.",
      "anyOf": [
        {
          "type": "boolean"
        },
        {
          "$ref": "#/$defs/Placeholder"
        }
      ]
    },
    "omit_rate": {
      "anyOf": [
        {
          "maximum": 1,
          "minimum": 0,
          "type": "number"
        },
        {
          "type": "null"
        },
        {
          "$ref": "#/$defs/NonNegativeNumberText"
        },
        {
          "$ref": "#/$defs/Placeholder"
        }
      ],
      "default": null
    },
    "omit_when": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null
    },
    "gen": {
      "anyOf": [
        {
          "const": "wave",
          "type": "string"
        },
        {
          "$ref": "#/$defs/Placeholder"
        }
      ]
    },
    "base": {
      "$ref": "#/$defs/Value"
    },
    "amplitude": {
      "$ref": "#/$defs/Value"
    },
    "period": {
      "$ref": "#/$defs/Value"
    },
    "decimals": {
      "anyOf": [
        {
          "minimum": 0,
          "type": "integer"
        },
        {
          "type": "null"
        },
        {
          "$ref": "#/$defs/NonNegativeIntegerText"
        },
        {
          "$ref": "#/$defs/Placeholder"
        }
      ],
      "default": null
    }
  },
  "required": [
    "gen",
    "base",
    "amplitude",
    "period"
  ],
  "title": "Wave",
  "type": "object"
}
```
