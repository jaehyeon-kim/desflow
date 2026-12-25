# Checking and Validating

A model that runs without an error can still be wrong. How would you know? This page explains the ideas behind the checks. [Checking a Model](../studies/checking-a-model.md) has the steps and runs each one on the shop.

---

## Verification and Validation

There are two ways to be wrong, and they need different checks:

- **Your program does not do what you meant.** You wanted three packers and typed two. Looking for this is **verification**.
- **What you meant is not how the shop works.** The program is perfect, and the real packers take a break at eleven. Looking for this is **validation**.

![Verification checks the program (SimulationContext) against the model on paper; validation checks the program's results against the real packing shop](../../assets/diagrams/verify-and-validate.png)

You can do the first alone at your desk. For the second you need something from the real shop: its records, or the people who work there.

The checks below go from cheap to expensive. Start at the top.

---

## Read the Trace

Run a few orders and follow one of them through the records. It arrives, waits while everybody is busy, starts when a packer becomes free, and ends after its packing time. An order that starts while all packers are busy shows you a mistake at once.

It takes five minutes and finds most typing mistakes. [Streaming Out](../running-live/streaming-out.md#find-one-orders-records) shows how to pick one order out of a long run.

---

## Work a Case by Hand

Take the chance out. If an order comes every second and takes 4 seconds exactly, you can work out on paper what three packers do in 10 seconds: 4 orders finished, 5 still in the shop, packers 80% busy. The model must give exactly that. If it does not, something is wrong, and it cannot be bad luck.

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model.yaml:fixed"
    # Three packers; an order arrives every second and takes 4 seconds to pack
    resources:
      packers: {current_cap: 3, max_cap: 10}

    arrivals:
      orders: {dist: constant, value: 1, spawn: pack_order}

    services:
      packing: {dist: constant, value: 4}
    ```

    `desflow run checking_a_model.yaml` prints the 20 records of the run, which are its trace, then the statistics at 10 seconds.

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:fixed"
    def fixed_shop() -> SimulationContext:
        """Three packers, an order every second and 4 seconds to pack each, for 10 s."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=3, max_cap=10)
            .add_arrival("orders", dist="constant", value=1)
            .add_service("packing", dist="constant", value=4)
            .with_stats("typical", interval=3600)
        )
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:fixed"
    # Three packers; an order arrives every second and takes 4 seconds to pack
    FIXED = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="constant", value=1)},
        service={"packing": DistributionConfig(dist="constant", value=4)},
        resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
    )
    ```

Then try the extremes, where you also know the answer:

| One packer, 1.5 seconds for each order, one hour | What must happen |
|---|---|
| an order every 3 seconds | nobody waits, and the packer is busy half the time |
| an order every second | the queue grows without end: 3,599 arrive and 2,399 are finished |
| no orders | nothing happens |
| 100 packers | nobody waits |

---

## Check the Statistics Against Each Other

Some numbers must fit together in every model:

- **Every order is somewhere.** Orders started = orders finished + orders still in the shop. In [Measuring a Run](../first-model/measuring-a-run.md): 6,491 = 6,488 + 3.
- **[Little's law](queueing-basics.md#littles-law).** The average queue = orders a second × the mean wait. In the same run: 3.618 against 3.616.

If they do not fit, a task probably goes wrong somewhere, for example one that never gives its packer back. If they do fit, the counting is right. The packing times can still be wrong.

---

## Check Against a Formula

For simple queues there is an exact answer from mathematics. `desflow explain --verify` runs your model and puts the two side by side.

It helps even when your real model is too complicated for a formula. Make a simple version of it, with one task, no priorities and no breakdowns, and check that. Then add the rest. [Check Against Theory](../../how-to/analysis/check-against-theory.md) shows how.

---

## Compare With the Real Shop

This is the check that counts most for the people who use the answer. Give the model what happened in a real hour and see if it tells the same story.

**The numbers will not be equal, so how close is close enough?** The real hour is one single hour, and single hours vary a lot. So compare it with single runs of the model and not with the average of all runs. In Checking a Model, the shop waited 2.6 seconds, and the model says 2.15 ± 0.15 on average. That looks different, but the 20 single runs behind that average go from 1.62 to 3.05. The two agree.

A real number outside all your single runs needs a reason. For a finer rule, use the **standard deviation**, which says how far a typical run lies from the average. You get it from the ±: multiply by the square root of the number of runs and divide by 2. Here that is 0.15 × √20 ÷ 2 = 0.34 seconds. Look for a reason when the real number is more than two of these away. The shop's 2.6 is 0.45 seconds away, not much more than one.

If they disagree, find out why before you change anything. It is easy to turn a number until the result fits, and then the model is right for the wrong reason.

If the shop does not exist yet, there is nothing to compare with. Then the assumptions carry the weight, and somebody who knows such shops should check them. Say so in the report.

---

## Test the Sensitivity

Some of your numbers are guesses. **Sensitivity analysis** asks: if this guess is a bit wrong, do I still make the same decision?

[Parameter Sweeps](../studies/parameter-sweeps.md) does it for the number of orders. With three packers, 6% more orders take the wait from 2.15 to 4.52 seconds. With four, the wait stays below 0.34 seconds at every rate tried. So if you plan with three, measure the orders carefully. If you plan with four, the guess is good enough.

---

## Key Takeaways

- Ask both questions: does the program do what I meant, and is what I meant true?
- Start with cases where you know the answer, without any chance in them.
- Compare one real hour with single runs, not with the average.
- Find out which of your guesses the decision depends on.
- Keep the checks as tests, so that they run again after each change.

[Common Mistakes](common-mistakes.md) lists the mistakes that these checks find, and [Readiness and Reporting](readiness-and-reporting.md) what to tell others.

---

## Sources

- Banks et al., *Discrete-Event System Simulation*, chapter 10, read through [lecture notes on it](https://courses.ie.bilkent.edu.tr/ie324/wp-content/uploads/sites/4/2016/09/Validation.pdf): verification and validation, the trace, the reasonableness checks, review by someone else, calibration and the three-step approach.
- Law, "How to Conduct a Successful Simulation Study" (Winter Simulation Conference, 2003), read through [the paper](https://www.informs-sim.org/wsc03papers/009.pdf): credibility and the comparison with the existing system.
- The checks with Little's law, with a formula and with fixed gaps, the extreme-condition tests, the explanations and the shop examples are our own.
