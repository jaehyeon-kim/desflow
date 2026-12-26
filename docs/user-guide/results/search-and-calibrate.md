# Search and Calibrate: Best Setting, Match Real Data

An [experiment](experiments.md) compares the designs that you name. Here desflow chooses them for you. Use it for two questions: how many packers do I need? And which value makes my model behave like the real shop?

---

## Search for the Best Setting

Say what you want little of, what must hold, and what may change:

```yaml title="docs/snippets/yaml/search_experiment.yaml:search"
search:
  # A measure, or measures and controls with a weight each
  minimize: {Shop.resources.packers.current_cap: 1}
  # Limits every setting has to keep, in the form of checks
  keep:
    - {measure: tasks.pack_order.wait_mean, max: 2}
  controls:
    Shop.resources.packers.current_cap: {low: 2, high: 8, step: 1}
  trials: 20
```

In words: the fewest packers, between 2 and 8, so that the mean wait is at most 2 seconds. The answer is 4. The report adds that 2 and 3 would be cheaper but break the limit.

| Setting | What you write |
|---|---|
| `minimize` or `maximize` | a measure, or several with a weight each, such as the cost of a packer and the cost of a second of waiting |
| `keep` | limits, written like [checks](experiment-results.md#check-results): plain numbers, in seconds for a wait |
| `controls` | the paths to change, from `low` to `high`. Whole numbers need a `step` |
| `trials` | how many settings to try. The default is 60. If there are fewer, all are tried |

---

## Fit a Model to Observed Values

You measured how long customers wait, but nobody knows how many come. Turn the question round: which arrival rate gives the wait that you saw? This is called **calibration**:

```yaml title="docs/snippets/yaml/calibration_experiment.yaml:match"
observed: {file: checking_a_model_observed.csv}

search:
  # Measures of the observed file, with how much each counts
  match: {tasks.pack_order.wait_mean: 1, resources.packers.utilization_avg: 1}
  controls:
    Shop.arrival.orders.rate: {low: 1.5, high: 2.1}
  trials: 20
```

`match` lists measures from your file of [observed values](experiment-results.md#compare-with-observed-values), and how much each one counts. The answer here is about 1.84 orders a second.

**Look at the range as well.** The report says that every rate from 1.78 to 1.93 fits as well. A narrow range means that your data settles the question. A wide one means that it does not, and you need to measure something else too.

**Then test it with other numbers.** The model was made to agree with these values, so it is no surprise that it does. Keep some observed values aside and compare the model with them.

---

## How Sure Is the Answer?

- **Luck plays a part.** The best of many trials was partly lucky. So the best settings run again with new seeds and three times as many runs, and only these count.
- **There may be a better one**, unless every setting was tried. The report says which it was. More `trials` help.
- **First wide, then close:** the search first spreads its trials over the whole range, and then looks around the best so far. All trials meet the same customers.

A search stands alone: no `variants`, `sweep`, `compare`, `checks` or `inputs_range` beside it, and no `precision`. Put its answer, `best.yaml`, into a normal experiment for these.
