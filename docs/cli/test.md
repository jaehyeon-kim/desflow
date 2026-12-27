# desflow test

Runs the tests that a file holds, and reports each statistic that differs. A test names a seed, an end time and the statistics that the run must give. It needs no service, because the model runs with no sinks and no ingress.

These lines use the `shop.yaml` of [desflow check](check.md), which holds one test:

```bash
desflow test shop.yaml
desflow test shop.yaml --fix --var PACKERS=2
```

It prints `ok shop.yaml: two packers` for a test that passes, and exits with 1 when one fails.

`--fix` writes the measured statistics into the file, for a new test or after a change that you meant. Read what it wrote before you keep it.

The tests of a builder file stand in a `tests.yaml` beside it. [Test a Model](../how-to/analysis/test-a-model.md) writes tests step by step.

## Help

<!-- help: desflow test -->
