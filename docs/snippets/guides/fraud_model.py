"""The Data for a Fraud Model page: joins the payments to their answers and scores a rule.

Needs pandas (pip install pandas), and the files that fraud_data.yaml wrote.
Run it with: python fraud_model.py
"""

# --8<-- [start:join]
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
# --8<-- [end:join]


# --8<-- [start:score]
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
# --8<-- [end:score]
