# desflow dist

Turns a mean and a standard deviation into the parameters of a distribution, and back. A gamma, for example, takes a `shape` and a `scale`, which nobody measures:

```bash
desflow dist gamma --mean 1.5 --std 0.4832
```

```text
parameters: shape 9.63671, scale 0.155655
mean 1.5, std 0.4832
variability: low (std / mean 0.322)
with no random generator, every draw is 1.5
YAML: {dist: gamma, shape: 9.63671, scale: 0.155655}
Python: dist="gamma", shape=9.63671, scale=0.155655
```

The `YAML` line goes under a name in `services` or `arrivals` of a blueprint. The `Python` line holds the arguments of `add_service` and `add_arrival` in the builder, and of `DistributionConfig` in the low-level API.

## Convert Back to Moments

Give the parameters, and it prints the mean and the standard deviation:

```bash
desflow dist exponential --rate 0.4
desflow dist constant --value 4
desflow dist uniform --low 0.7 --high 2.7
desflow dist gamma --shape 9.63671 --scale 0.155655
```

A triangular also takes its most likely value, as `--mode`:

```bash
desflow dist triangular --low 0.55 --mode 1.2 --high 2.84
```

```text
parameters: low 0.55, mode 1.2, high 2.84
mean 1.53, std 0.481785
variability: low (std / mean 0.315)
with no random generator, every draw is 1.53
YAML: {dist: triangular, low: 0.55, mode: 1.2, high: 2.84}
Python: dist="triangular", low=0.55, mode=1.2, high=2.84
```

`poisson` takes `--mean`, and `geometric` takes `--p`, the chance of success on each try:

```bash
desflow dist geometric --p 0.25
```

## List the Families

```bash
desflow dist
```

[Choosing Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/choosing-inputs/#measured-times) helps to pick a family.

## Help

```text
Usage: desflow dist [OPTIONS] [FAMILY]

  List the distribution families, or convert parameters to a mean and std and
  back.

  Exits 1 for a family with no formula from a mean and std.

Arguments:
  FAMILY <str>  A family, such as gamma. Leave it out to list every family.

Options:
  --rate X   Events per second.
  --mean X   The mean, a parameter or, with --std, the mean to convert from.
  --std X    The std, a parameter or, with --mean, the std to convert from.
  --low X    The lowest value.
  --value X  A constant's time.
  --high X   The highest value.
  --mode X   The most likely value.
  --shape X  The shape.
  --scale X  The scale.
  --p X      The chance of success on each try.
  --help     Show this message and exit.

  Examples:

    # List the distribution families

    $ desflow dist

    # Show the parameters and rules of one family

    $ desflow dist gamma

    # Convert a mean and standard deviation to gamma parameters

    $ desflow dist gamma --mean 1.5 --std 0.4832
```
