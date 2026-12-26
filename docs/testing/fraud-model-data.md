# Data for a Fraud Model

You want to train or test a model that finds stolen cards. Real fraud data is secret, and nobody knows every fraud in it. A simulation knows them all. This page makes 30 days of payments with the right answers in a folder of their own, splits them by time, and lets the thieves change what they do near the end.

---

## Before You Start

- Install `pip install "desflow[parquet]" pandas`.
- [Scenarios](../user-guide/live-runs-and-connectors/scenarios.md) explains the step that changes the thieves.
- Do you only want to see the pattern? [A Stolen Card](../gallery/data-generation/payments-and-bets.md#a-stolen-card) is a smaller example, with the marks in the records.

---

## Cards and Thieves

There are 200 cards. The owner of a card pays about every eight hours. After one payment in 200 the card is stolen. The thief pays every five minutes and much more, until the bank blocks the card:

```yaml title="docs/snippets/yaml/fraud_data.yaml:cards"
variables:
  thief_amount: 900  # what a thief spends in one payment, on average

services:
  owner_gap: {dist: exponential, mean: 8 h}
  thief_gap: {dist: exponential, mean: 5 min}

arrivals:
  cards:
    initial: 200
    key: {gen: sequence, format: "card-{}", start: 1}
    attributes: {stolen: 0}
    spawn: owner_waits
```

So a fraud follows from what happens to the card. It is not drawn at random for each record, and a model can learn it from the size of the payments and the time between them.

---

## Keep the Answer out of the Data

A model that sees the answer learns nothing. The task `payment` writes what a bank would see. The task `answer` writes the label, with the same `payment_id`:

```yaml title="docs/snippets/yaml/fraud_data.yaml:payment"
payment:
  payload:
    payment_id: {gen: sequence, start: 1}
    day: {gen: expr, expr: "t / 86400", decimals: 4}
    amount:
      gen: when
      condition: attr.stolen == 1
      then:
        gen: expr
        expr: round(registry['Bank.variables.thief_amount'] * share, 2)
        names:
          share: {gen: uniform, low: 0.5, high: 1.5}
      else: {gen: uniform, low: 5, high: 200, decimals: 2}
  next: answer
# The label, as a record of its own
answer:
  payload:
    payment_id: {gen: upstream, path: payment_id}
    fraud: {gen: expr, expr: attr.stolen}
  spawn:
    task: late_answer
    after: 7 days
    args:
      payment_id: {gen: upstream, path: payment_id}
      fraud: {gen: attr, name: stolen}
  next:
    when:
      - {condition: attr.stolen == 1, task: thief_goes_on}
    default: owner_goes_on
```

The answer has the time of the payment, so it is known at once. In a real bank it comes days or weeks later. So the `spawn` of `answer` also starts a second task a week after each payment, while the card goes on paying. Its `args` are read at the payment, so the answer is right even when the card has been blocked since. The second task writes them with the later time:

```yaml title="docs/snippets/yaml/fraud_data.yaml:late"
# What the bank learns a week later, from the values that `args` handed on
late_answer:
  payload:
    payment_id: {gen: expr, expr: arg.payment_id}
    fraud: {gen: expr, expr: arg.fraud}
```

**Train only on what was known.** On day 21 a bank has the late answers up to that day, so those of the payments of the first 14 days. The payments of the last week have no late answer yet. [A Point-in-Time Training Set](../gallery/data-generation/training-and-test-data.md#a-point-in-time-training-set) does the same for the features.

**The name of a task is in the record too.** So all payments come from one task. With a task of its own for the thief, `task` would give the answer away.

---

## Split by Time

Train on the past and test on the future, as in real life. The sinks do it: the first 21 days go to one folder, and the rest to another. The answers, the late answers and the change of the thieves have their own folders:

```yaml title="docs/snippets/yaml/fraud_data.yaml:sinks"
egress:
  # The first 21 days, to train on
  - type: Jsonl
    config: {default_path: data/train/payments.jsonl}
    when:
      expr: "record.stream_type == 'event' and record.task == 'payment' and
        record.value.day < 21"
  # The days after them, to test on
  - type: Jsonl
    config: {default_path: data/test/payments.jsonl}
    when:
      expr: "record.stream_type == 'event' and record.task == 'payment' and
        record.value.day >= 21"
  # Which payments were fraud
  - type: Jsonl
    config: {default_path: data/answers/answers.jsonl}
    when: {expr: "record.stream_type == 'event' and record.task == 'answer'"}
  # The same answers, each a week after its payment
  - type: Jsonl
    config: {default_path: data/late_answers/answers.jsonl}
    when: {expr: "record.stream_type == 'event' and record.task == 'late_answer'"}
  # When the thieves changed
  - type: Jsonl
    config: {default_path: data/changes/changes.jsonl}
    when: labels
```

---

## Let the Thieves Change

From day 26 the thieves spend much less. The step has a `record`, so the exact time of the change is written to `data/changes`: `sim_ts` 2246400, which is 26 days, with the old value, the new one and `drift: smaller_thefts`:

```yaml title="docs/snippets/yaml/fraud_data.yaml:drift"
scenario:
  # The thieves become careful: from day 26 they spend much less
  - at: 26 days
    path: Bank.variables.thief_amount
    value: 150
    record: {drift: smaller_thefts}
```

---

## Join and Score

Run the simulation. It takes a few seconds. **Delete the folder `data` before you run it again.** A second run adds its files to those of the first, and then every payment is there twice and the scores are wrong:

```bash
desflow run fraud_data.yaml
python fraud_model.py
```

Each file has a random part in its name, such as `payments_87ae4479.jsonl`, so the script reads all files of a folder. It joins the answers to the payments. It also adds a feature that uses only the past of the card: the time since its last payment.

```python title="docs/snippets/guides/fraud_model.py:join"
from pathlib import Path

import pandas as pd


def read(folder):
    """Every line of the files in a folder, as one table."""
    files = Path("data", folder).glob("*.jsonl")
    return pd.concat([pd.read_json(file, lines=True) for file in files])


answers = read("answers")[["payment_id", "fraud"]]
if answers["payment_id"].duplicated().any():
    raise SystemExit("data holds more than one run: delete the folder and run again")

# The gap looks back over the split: the first test payment of a card follows its last
# payment in the training days. A payment never sees a later one
rows = pd.concat([read("train"), read("test")]).sort_values(["key", "sim_ts"])
rows["gap"] = rows.groupby("key")["sim_ts"].diff()  # seconds since the last one
rows = rows[["payment_id", "key", "day", "amount", "gap"]].merge(answers)
train, test = rows[rows["day"] < 21], rows[rows["day"] >= 21]
```

Your model takes the place of these two rules. The first knows the largest payment of an owner in the training days, and flags all above it. The second flags a payment that comes within 20 minutes of the last one:

```python title="docs/snippets/guides/fraud_model.py:score"
def score(rows, flagged):
    """The share of the flagged payments that are fraud, and of the fraud that is found."""
    right = (flagged & (rows["fraud"] == 1)).sum()
    return {
        "precision": round(float(right / flagged.sum()), 2) if flagged.any() else None,
        "recall": round(float(right / (rows["fraud"] == 1).sum()), 2),
    }


limit = train.loc[train["fraud"] == 0, "amount"].max()  # learnt from the training days
before, after = test[test["day"] < 26], test[test["day"] >= 26]
for name, rows in [("train", train), ("day 21 to 26", before), ("after day 26", after)]:
    print(name, len(rows), "payments,", round(rows["fraud"].mean() * 100, 1), "% fraud")
    print("  amount above", limit, score(rows, rows["amount"] > limit))
    print("  gap under 20 minutes", score(rows, rows["gap"] < 1200))
```

```text
train 12636 payments, 2.3 % fraud
  amount above 199.96 {'precision': 1.0, 'recall': 1.0}
  gap under 20 minutes {'precision': 0.38, 'recall': 1.0}
day 21 to 26 3091 payments, 2.2 % fraud
  amount above 199.96 {'precision': 1.0, 'recall': 1.0}
  gap under 20 minutes {'precision': 0.37, 'recall': 0.96}
after day 26 2526 payments, 3.5 % fraud
  amount above 199.96 {'precision': 0.83, 'recall': 0.11}
  gap under 20 minutes {'precision': 0.48, 'recall': 1.0}
```

**The rule on the amount looks perfect, and then it fails.** After the change it finds only 11% of the fraud. The rule on the gap still finds all of it, with more false alarms. A test on the days before the change would never have shown this.

---

## Make It Your Own

- **Harder:** bring `thief_amount` closer to what owners pay from the start.
- **More fraud, or less:** change the weights of `owner_goes_on`.
- **A slow change:** write several steps, such as 750 on day 22, 600 on day 23 and so on, each with its `record`.
- **Another seed:** `desflow run fraud_data.yaml --seed 7`, into an empty `data` folder. Train on one seed and test on another to see whether the model learnt the pattern or the cards.

---

## Full File

??? example "Full file"

    ```yaml title="docs/snippets/yaml/fraud_data.yaml"
    # The Data for a Fraud Model page: 200 cards pay for 30 days, and thieves take some of
    # them. The answers go to a folder of their own, and the payments are split by time.
    # Run it with: desflow run fraud_data.yaml
    simulation:
      sim_id: Bank
      factor: 0
      random_seed: 42
      logical_start_time: 2026-01-01T00:00:00

    variables:
      thief_amount: 900  # what a thief spends in one payment, on average

    services:
      owner_gap: {dist: exponential, mean: 8 h}
      thief_gap: {dist: exponential, mean: 5 min}

    arrivals:
      cards:
        initial: 200
        key: {gen: sequence, format: "card-{}", start: 1}
        attributes: {stolen: 0}
        spawn: owner_waits

    tasks:
      payment:
        payload:
          payment_id: {gen: sequence, start: 1}
          day: {gen: expr, expr: "t / 86400", decimals: 4}
          amount:
            gen: when
            condition: attr.stolen == 1
            then:
              gen: expr
              expr: round(registry['Bank.variables.thief_amount'] * share, 2)
              names:
                share: {gen: uniform, low: 0.5, high: 1.5}
            else: {gen: uniform, low: 5, high: 200, decimals: 2}
        next: answer
      # The label, as a record of its own
      answer:
        payload:
          payment_id: {gen: upstream, path: payment_id}
          fraud: {gen: expr, expr: attr.stolen}
        spawn:
          task: late_answer
          after: 7 days
          args:
            payment_id: {gen: upstream, path: payment_id}
            fraud: {gen: attr, name: stolen}
        next:
          when:
            - {condition: attr.stolen == 1, task: thief_goes_on}
          default: owner_goes_on

      # What the bank learns a week later, from the values that `args` handed on
      late_answer:
        payload:
          payment_id: {gen: expr, expr: arg.payment_id}
          fraud: {gen: expr, expr: arg.fraud}

      # The owner of the card pays about three times a day
      owner_waits: {service: owner_gap, payload: null, next: payment}
      owner_goes_on:
        payload: null
        next:
          weights: {owner_waits: 995, theft: 5}

      # A thief pays every five minutes, until the bank blocks the card
      theft:
        payload: null
        set: {stolen: 1}
        next: thief_waits
      thief_waits: {service: thief_gap, payload: null, next: payment}
      thief_goes_on:
        payload: null
        next:
          weights: {thief_waits: 4, blocked: 1}
      blocked:
        payload: null
        set: {stolen: 0}
        next: owner_waits

    scenario:
      # The thieves become careful: from day 26 they spend much less
      - at: 26 days
        path: Bank.variables.thief_amount
        value: 150
        record: {drift: smaller_thefts}

    egress:
      # The first 21 days, to train on
      - type: Jsonl
        config: {default_path: data/train/payments.jsonl}
        when:
          expr: "record.stream_type == 'event' and record.task == 'payment' and
            record.value.day < 21"
      # The days after them, to test on
      - type: Jsonl
        config: {default_path: data/test/payments.jsonl}
        when:
          expr: "record.stream_type == 'event' and record.task == 'payment' and
            record.value.day >= 21"
      # Which payments were fraud
      - type: Jsonl
        config: {default_path: data/answers/answers.jsonl}
        when: {expr: "record.stream_type == 'event' and record.task == 'answer'"}
      # The same answers, each a week after its payment
      - type: Jsonl
        config: {default_path: data/late_answers/answers.jsonl}
        when: {expr: "record.stream_type == 'event' and record.task == 'late_answer'"}
      # When the thieves changed
      - type: Jsonl
        config: {default_path: data/changes/changes.jsonl}
        when: labels

    run: {until: 30 days}
    ```
