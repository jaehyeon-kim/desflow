# Arrivals and Services

How often does an order come in? How long does it take to pack one? The answers decide how busy your model is, and they are never the same twice. In desflow, an **arrival** says how often something comes, and a **service** says how long a piece of work takes. Both draw a new time whenever one is needed:

![The first five orders arrive at 0.628, 4.934, 5.024, 6.250 and 9.548 seconds; each gap, from 0.09 to 4.31 seconds, is a new draw from an exponential distribution with rate 0.5, one order every 2 seconds on average](../../assets/diagrams/arrival-timeline.png)

These are the first orders of the shop in [First Simulation](../../learn/first-model/first-simulation.md). They come every 2 seconds on average, and still two of them come almost together.

---

## Write an Arrival or a Service

Name a **distribution** with `dist`, and give its numbers. An arrival also names the task that each order starts:

=== "YAML"

    ```yaml title="docs/snippets/yaml/arrivals_services.yaml:exponential"
    # under arrivals: an order every 2 seconds on average
    orders: {dist: exponential, rate: 0.5, spawn: pack}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_services.py:builder-exponential"
    # An order every 2 s on average, each starting the task pack
    app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/arrivals_services.py:low-level-exponential"
    gap = DistributionConfig(dist="exponential", rate=0.5)  # an order every 2 s on average
    ```

`rate` is how many come in a second. If you know the time between two of them, give `mean` instead:

=== "YAML"

    ```yaml title="docs/snippets/yaml/arrivals_services.yaml:exponential-mean"
    # under arrivals: a phone order every 6 minutes on average, given as the mean gap
    phone_orders: {dist: exponential, mean: 6 min, spawn: pack}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_services.py:builder-exponential-mean"
    # A phone order every 6 min (360 s) on average, given as the mean gap
    app.add_arrival("phone_orders", dist="exponential", mean=360, spawn="pack")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/arrivals_services.py:low-level-exponential-mean"
    # A phone order every 6 min (360 s) on average: the config keeps rate, 1 / 360
    phone_gap = DistributionConfig(dist="exponential", mean=360)
    assert phone_gap.rate == 1 / 360 and phone_gap.mean is None
    ```

A service is written the same way, without `spawn`. These four show a fixed smallest time, a packing station that wears out, and two that come from measurements:

=== "YAML"

    ```yaml title="docs/snippets/yaml/arrivals_services.yaml:families"
    # under services: a hard minimum, a time to failure, a histogram of data, and
    # weighted values
    labelling: {dist: truncated_normal, mean: 1 s, std: 1 s, low: 0.2 s}
    station_failure: {dist: weibull, shape: 1.5, scale: 10 min}
    measured_packing: {dist: empirical, edges: [1 s, 2 s, 3 s, 4 s], counts: [5, 3, 2]}
    scanning: {dist: empirical, values: [0.5 s, 2 s], weights: [4, 1]}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_services.py:builder-families"
    # A hard minimum, a time to failure, a histogram of data, and weighted values
    app.add_service("labelling", dist="truncated_normal", mean=1.0, std=1.0, low=0.2)
    app.add_service("station_failure", dist="weibull", shape=1.5, scale=600)
    app.add_service(
        "measured_packing", dist="empirical", edges=[1, 2, 3, 4], counts=[5, 3, 2]
    )
    app.add_service("scanning", dist="empirical", values=[0.5, 2], weights=[4, 1])
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:families"
    # A hard minimum, a time to failure, a histogram of data, and weighted values
    labelling = DistributionConfig(dist="truncated_normal", mean=1.0, std=1.0, low=0.2)
    station_failure = DistributionConfig(dist="weibull", shape=1.5, scale=600)
    measured_packing = DistributionConfig(
        dist="empirical", edges=[1, 2, 3, 4], counts=[5, 3, 2]
    )
    scanning = DistributionConfig(dist="empirical", values=[0.5, 2], weights=[4, 1])
    ```

---

## Which Distribution?

Not sure? Use `exponential` for the gaps between customers who do not know of each other, and `lognormal` or `gamma` for the time that people need for work. When you have measured times, let `desflow fit` choose, as [All Fitting Options](input-fitting.md) shows.

| Family | Use it for | Parameters |
|---|---|---|
| [`exponential`](../../reference/distributions.md#exponential) | Gaps between arrivals that happen independently of each other: orders, calls, visits. Many short gaps and a few long ones, with mean `1 / rate`. | `rate`, or `mean` in its place |
| [`normal`](../../reference/distributions.md#normal) | Work with a typical time and a small, symmetric spread. | `mean`, `std` |
| [`truncated_normal`](../../reference/distributions.md#truncated_normal) | Work with a typical time and a hard minimum. | `mean`, `std`, `low` |
| [`lognormal`](../../reference/distributions.md#lognormal) | Times that are never negative and now and then much longer: repairs, support calls. | `mean`, `std` |
| [`constant`](../../reference/distributions.md#constant) | Fixed times: a conveyor, a setup, a step that takes no time. | `value` |
| [`uniform`](../../reference/distributions.md#uniform) | Any time in a range, all equally likely, when only the range is known. | `low`, `high` |
| [`triangular`](../../reference/distributions.md#triangular) | An expert's estimate: the shortest, the most likely and the longest time. | `low`, `mode`, `high` |
| [`gamma`](../../reference/distributions.md#gamma) | Times less variable than exponential, with a shape above 1. A whole-number shape is the Erlang distribution: that many exponential steps in a row. | `shape`, `scale` |
| [`weibull`](../../reference/distributions.md#weibull) | Time to failure: a shape below 1 fails early, a shape above 1 wears out. | `shape`, `scale` |
| [`empirical`](../../reference/distributions.md#empirical) | Times taken from real data, when no family fits. | `values` with `weights`, or `edges` with `counts` |
| [`poisson`](../../reference/distributions.md#poisson) | A count of events in a period, such as the orders in a minute: whole numbers from 0. | `mean` |
| [`geometric`](../../reference/distributions.md#geometric) | The number of tries up to and including the first success: whole numbers from 1. | `p` |

This is what they look like. The vertical line is the mean:

![Histograms of 200,000 draws from each of the ten families of times, with the mean marked. Exponential falls away from 0. Normal with mean 1 and std 1 has a pile at 0, where negative draws are raised; truncated normal has none. Lognormal has a long right tail, and constant is one value. Uniform is flat between 1 and 2, and triangular rises to 1.25 and falls to 2.25. Gamma and weibull are skewed to the right, and the empirical histogram has three flat bins](../../assets/charts/distribution-shapes.png)

**Do you know only the mean and the spread?** `desflow dist` works out the numbers and prints a line to copy:

```bash
desflow dist gamma --mean 1.5 --std 0.5
```

<!-- records: arrivals-dist -->
```text
parameters: shape 9, scale 0.166667
YAML: {dist: gamma, shape: 9, scale: 0.166667}
Python: dist="gamma", shape=9, scale=0.166667
```

??? example "What each family accepts"

    - `exponential`: `rate` above 0, in events per second: 0.5 is one every 2 seconds on average, 2.0 is two a second. `rate` is the one parameter that is not a time, so it takes no duration. In its place, `mean` gives the average gap, above 0, as seconds or a duration: `mean: 2` is `rate: 0.5`. Both, or neither, is refused.
    - `normal`: `mean`, and `std` 0 or more (0 when left out). A `std` of 0 gives the mean every time. A draw can be negative, and a draw below 0 is raised to 0. In a wide normal, these raised draws raise the mean, so use `truncated_normal` instead.
    - `truncated_normal`: `mean`, `std` 0 or more, and `low`, 0 when left out. With `std` 0, `mean` must be at least `low`. A draw below `low` is thrown away and drawn again, so no draws pile up at the limit. The mean is therefore the truncated distribution's own: 1.29 seconds for `mean: 1, std: 1, low: 0`. The higher `low` is above the mean, the fewer plain draws are kept. So when `low` is more than half a standard deviation above the mean, `truncated_normal` draws from an exponential proposal instead (Robert, 1995), which stays exact and fast for any `low`.
    - `lognormal`: `mean` above 0 and `std` 0 or more (0 when left out). Both describe the times you get, not the underlying normal. desflow converts them.
    - `constant`: `value` 0 or more. It uses no random number at all. A constant of 0 takes no time.
    - `uniform`: `low` and `high`, with `low < high`. The mean is halfway between them.
    - `triangular`: `low`, `mode` and `high`, all required, with `low <= mode <= high` and `low < high`. The mean is (low + mode + high) ÷ 3.
    - `gamma`: `shape` and `scale`, both above 0. The mean is shape × scale and the variance shape × scale². From a mean and a standard deviation: shape = (mean ÷ std)² and scale = std² ÷ mean, so a mean of 1.5 seconds with a std of 0.5 is shape 9 and scale 0.1667.
    - `weibull`: `shape` and `scale`, both above 0. The mean is scale × gamma(1 + 1 ÷ shape), where gamma is the gamma function.
    - `empirical`: either `values`, each equally likely unless the optional `weights` give one weight per value; or a histogram of `edges` and `counts`, with one count per bin. A histogram draw picks a bin in proportion to its count, then any time inside the bin, all equally likely. Weights and counts are 0 or more and add up to more than 0, and edges increase. The lists are taken when the model is loaded, so an `empirical` distribution has no registry path and does not change while the run goes on.
    - `poisson`: `mean` 0 or more. Every draw is a whole number from 0, and the mean and the variance are both `mean`.
    - `geometric`: `p` above 0 and at most 1. Every draw is a whole number from 1, with mean 1 ÷ `p`.

**Avoid a wide `normal`.** A time cannot be negative, so desflow raises a negative draw to 0. When the spread is as large as the mean, that happens to 16 draws in 100, and the average time becomes longer than you asked for. `truncated_normal` does not have this problem.

---

## Use Your Own Measurements

`empirical` draws from values that you give, with how often each one comes. Here a batch comes 1 second after the last one three times in four, and 5 seconds after it otherwise:

=== "YAML"

    ```yaml title="docs/snippets/yaml/arrivals_services.yaml:weighted-arrival"
    # under arrivals: a gap of 1 second three times in four, and 5 seconds otherwise
    batches: {dist: empirical, values: [1 s, 5 s], weights: [3, 1], spawn: pack}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_services.py:builder-weighted-arrival"
    # A gap of 1 s three times in four, and 5 s otherwise
    app.add_arrival(
        "batches", dist="empirical", values=[1, 5], weights=[3, 1], spawn="pack"
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:weighted-gap"
    # A gap of 1 s three times in four, and 5 s otherwise
    batches = DistributionConfig(dist="empirical", values=[1, 5], weights=[3, 1])
    ```

To repeat the recorded times themselves, one after another, see [Replay and Message Arrivals](arrivals-from-data.md).

---

## Write Times as Durations

=== "YAML"

    ```yaml title="docs/snippets/yaml/arrivals_services.yaml:durations"
    # under services: every time-valued parameter takes a duration
    gift_wrapping: {dist: lognormal, mean: 5 min, std: 3 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:durations"
    # A text with a unit, or a number of seconds
    app.add_service("gift_wrapping", dist="lognormal", mean="5 min", std="3 min")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:durations"
    # Seconds only: 5 minutes, and 3 minutes
    gift_wrapping = DistributionConfig(dist="lognormal", mean=300, std=180)
    ```

---

## Repeat a Run

With the same seed, a run draws the same times again. That lets you compare two versions of a model fairly:

=== "YAML"

    ```yaml title="docs/snippets/yaml/arrivals_services.yaml:seed"
    # The same draws on every run; leave it out to draw a seed and log it
    random_seed: 42
    ```

    `desflow run arrivals_services.yaml --seed 7` overrides it without editing the file.

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_services.py:builder-seed"
    # The same draws on every run; leave it out to draw a seed and log it
    app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/arrivals_services.py:low-level-seed"
    sampler = Sampler(seed=42)  # the same draws on every run
    ```

    In the low-level API you draw yourself, from the current values:

    ```python title="docs/snippets/pages/arrivals_services.py:low-level-draw"
    seconds = sampler.sample(packing)  # one draw, in seconds, from the current values
    ```

A low-level `Sampler()` without a seed draws nothing at random: every draw is the average. If a blueprint or the builder has no seed, desflow picks one and tells you, so you can still repeat a surprising run:

<!-- records: seed-line-builder -->
```text
No random_seed was given, so this run uses 3166812249. Pass random_seed=3166812249 to repeat it.
```

[Randomness and Seeds](../../learn/first-model/randomness-and-seeds.md) explains why one run is not enough.

---

## Each Distribution Has Its Own Random Numbers

Add a new arrival to a model, and the others draw exactly what they drew before. This matters when you compare: a difference in the result comes from your change, not from other random numbers.

![With the seed 42, the first run draws arrival.orders and service.packing; the second run, with returns added, draws the same numbers from those two streams and adds a stream of its own, arrival.returns](../../assets/diagrams/seed-sequences.png)

It works because each distribution has a random stream of its own, made from the seed and its name, such as `arrival.orders`. The name of the simulation does not count. The numbers come from the default generator of NumPy, and its `SeedSequence` turns the seed and a hash of the name into the start of the stream. Your own code can take a stream too:

=== "YAML"

    A Python function that the blueprint calls with `!python` receives the `context`. Use `context.sampler.generator("<name>")` there.

=== "Builder"

    A process receives the context:

    ```python title="docs/snippets/pages/shop_forms.py:stream"
    def visitors(context):
        """Draws from a random stream of its own, named visitors."""
        stream = context.sampler.generator("visitors")
        while True:
            yield context.env.timeout(stream.exponential(10))

    app.add_process(visitors)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/arrivals_services.py:streams"
    # Each registered distribution draws from the stream named by its path without
    # the sim id; register the parameters, and sample() picks the stream
    registry = SimulationRegistry(simpy.Environment())
    registry.register_sim_parameter(SimParameter(sim_id="Shop", arrival={"orders": gap}))
    assert gap.stream == "arrival.orders"
    stream = Sampler(seed=42).generator("arrival.orders")  # the same seed, the same name
    assert stream is not None and sampler.sample(gap) == stream.exponential(2.0)
    ```

A model without any randomness is sometimes useful, for example in a test. Do not read its waiting times as average waiting times: [variation lengthens waits](../../learn/concepts/queueing-basics.md#variation-lengthens-waits), and this model has none.

=== "YAML"

    ```yaml title="docs/snippets/yaml/shop_forms.yaml:fixed"
    packing: {dist: constant, value: 3 s}  # every order takes exactly 3 seconds
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:fixed"
    # Every order takes exactly 3 seconds
    app.add_service("packing", dist="constant", value=3)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/arrivals_services.py:no-generator"
    fixed = Sampler()  # no random generator: every draw is the mean, or the value
    assert fixed.sample(packing) == 3.0 and fixed.sample(gap) == 2.0
    assert fixed.sample(checking) == 1.5  # shape × scale
    ```

---

## Change the Times During a Run

Double the orders at noon, or slow the packers down: every number of a distribution can change while the run goes on. Its name is the simulation, `arrival` or `service`, the name and the number, such as `Shop.arrival.orders.rate` or `Shop.service.packing.mean`. [Change Values During a Run](../live-runs-and-connectors/live-parameters.md) shows how to send a change.

The next draw uses the new value. An order that is being packed keeps the time that it drew. A value that makes no sense is refused, and the old one stays:

=== "YAML"

    A scenario step or a message with a wrong value writes the line below to the log.

=== "Builder"

    A scenario step or a message with a wrong value writes the line below to the log.

=== "Low-level"

    ```python title="docs/snippets/pages/arrivals_services.py:refused"
    packing_path = "Shop.service.packing.std"
    registry.register_sim_parameter(
        SimParameter(sim_id="Shop", service={"packing": packing})
    )
    registry.update(packing_path, -1.0)  # refused with an error log line
    assert registry.get(packing_path).value == 0.5  # the old value stays
    ```

<!-- records: refused-update -->
```text
Invalid value for 'Shop.service.packing.std': normal std must be 0 or more, got -1.0. Update ignored.
```

The family itself cannot change, so a `normal` stays a `normal`. An `empirical` has no numbers to change.

---

## Mistakes desflow Finds

A wrong number stops the model before it runs, with a message that says why:

=== "YAML"

    The message also names the file and the line: `shop.yaml:3: services.packing: Value error, normal std must be 0 or more, got -1.0`.

=== "Builder"

    `app.add_service` and `app.add_arrival` raise a `ValueError`:

    ```python title="docs/snippets/pages/shop_forms.py:refused"
    try:
        app.add_service("checking", dist="normal", mean=3.0, std=-1.0)
    except ValueError as error:
        print(error)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/arrivals_services.py:invalid"
    refused: List[Dict[str, Any]] = [
        {"dist": "normal", "mean": 3.0, "std": -1.0},  # out of range
        {"dist": "normal", "mean": 3.0, "rate": 2.0},  # a parameter normal does not take
        {"dist": "triangular", "low": 1.0, "mode": 3.0, "high": 2.0},  # mode above high
    ]
    for parameters in refused:
        try:
            DistributionConfig(**parameters)
        except ValueError as error:
            print(error)
    ```

<!-- records: invalid-parameters -->
```text
normal std must be 0 or more, got -1.0
normal does not take rate; it takes mean, std
triangular needs low <= mode <= high, got low 1.0, mode 3.0, high 2.0
```

It cannot find these two:

- **`rate: 30` for one order every 30 seconds.** That is 30 orders a second. Write `mean: 30`.
- **A gap of 0.** The orders come without end at one moment, and the run never stops, whatever `until` says.
