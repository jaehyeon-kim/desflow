# desflow fit

Finds the distribution that fits your measured times. It needs the `fit` extra: `uv tool install "desflow[fit]"`, or `pip install "desflow[fit]"`. The `fitting` example holds 40 packing times:

```bash
desflow examples get fitting --api yaml
desflow fit fitting/packing_times.csv --column packing_seconds --lower 0
```

<!-- records: cli-fit -->
```text
40 rows: 40 used, 0 missing, 0 invalid
family            status              AIC  KS stat KS p (approx.)  parameters or reason
exponential       rejected                                         its std is 1.5, the data's is 0.4832: more than 25% apart
normal            fitted            59.33    0.157         0.2504  mean=1.5, std=0.483218 (can draw below the lower bound 0)
lognormal         fitted            57.33  0.09406         0.8385  mean=1.50251, std=0.511854
truncated_normal  fitted            59.25   0.1558         0.2579  mean=1.49836, std=0.48579, low=0
constant          skipped                                          the values are not all equal
uniform           fitted            59.45    0.225        0.02923  low=0.7, high=2.7
triangular *      fitted            56.68   0.1258          0.511  low=0.546332, mode=1.2, high=2.83766
gamma             fitted            56.79   0.1157         0.6165  shape=9.55777, scale=0.15694
weibull           fitted            58.99   0.1502         0.2972  shape=3.33522, scale=1.67203
empirical         fitted                                           values: 40 numbers
* best: triangular
```

A lower [AIC](../user-guide/model-parts/input-fitting.md#aic-and-the-ks-test) is a better fit. The `triangular` has the lowest, 56.68. The `gamma` is so close that the data cannot tell the two apart, and [Fitting the Inputs](../learn/inputs/fit-the-inputs.md#try-both-close-fits) checks what the choice changes.

## Use the Fit in a Model

=== "YAML"

    `--out packing_fit.yaml` writes the best fit, and the blueprint includes the file:

    ```yaml title="examples/yaml/fitting.yaml:include"
    services:
      # The fitted distribution, read from the file desflow fit wrote
      packing: !include packing_fit.yaml
    ```

=== "Builder"

    `fit_column` fits the same column, and `settings()` goes into the service:

    ```python title="examples/builder/fitting_example.py:fit"
    times = read_column(DATA, "packing_seconds")
    result = fit_column(times, unit="s", lower=0)
    print(result.text())  # every candidate, its status and diagnostics
    ```

    ```python title="examples/builder/fitting_example.py:service"
    # The best candidate's settings, such as dist="triangular", low=0.546332
    .add_service("packing", **result.settings())
    ```

=== "Low-level"

    `fit_column` fits the same column, and `settings()` goes into a `DistributionConfig`:

    ```python title="examples/low-level/fitting_example.py:fit"
    result = fit_column(read_column(DATA, "packing_seconds"), unit="s", lower=0)
    print(result.text())  # every candidate, its status and diagnostics
    PARAMS = SimParameter(
        sim_id="Shop",
        # An order every 1.25 s on average (rate 0.8)
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.8)},
        # The best candidate's settings, such as dist="triangular", low=0.546332
        service={"packing": DistributionConfig(**result.settings())},
        resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
    )
    ```

## Options

- `--unit` is the unit of the data: `ms`, `s`, `min` or `h`. The result is in seconds.
- `--lower` and `--upper` are the lowest and the highest plausible value. A family that can draw above `--upper` is marked.
- `--candidates` names the families to try. Without it, all ten that fit times are tried.
- `--bins` offers your data as a histogram with that many bins.
- `--min-count` is the fewest values that a family is fitted to.
- `--tolerance` is how far the mean and the standard deviation of a fit may be from those of the data, as a share.
- `--drop-invalid` leaves out values that are not numbers or lie outside the bounds.
- `--out` writes the best fit as YAML that a blueprint can include, and `--plot` draws it against the data.

```bash
# Three families, a histogram of 8 bins, and the best fit written for the blueprint
desflow fit fitting/packing_times.csv --column packing_seconds --unit s --lower 0 --upper 10 --candidates triangular,gamma,empirical --bins 8 --min-count 30 --tolerance 0.2 --drop-invalid --out fitting/yaml/packing_fit.yaml --plot packing_fit.png
```

<!-- records: cli-fit-options -->
```text
40 rows: 40 used, 0 missing, 0 invalid
family            status              AIC  KS stat KS p (approx.)  parameters or reason
triangular *      fitted            56.68   0.1258          0.511  low=0.546332, mode=1.2, high=2.83766
gamma             fitted            56.79   0.1157         0.6165  shape=9.55777, scale=0.15694 (can draw above the upper bound 10)
empirical         fitted                                           edges: 9 numbers, counts: 8 numbers
* best: triangular
Wrote fitting/yaml/packing_fit.yaml
Wrote packing_fit.png
```

[All Fitting Options](../user-guide/model-parts/input-fitting.md) explains each option and the method.

## Help

<!-- help: desflow fit -->
