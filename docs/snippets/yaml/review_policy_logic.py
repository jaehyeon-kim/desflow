"""The two reviewers of review_policy.yaml. The order says which one answers."""

import math


def review(request):
    """Asks the rule, or a small model in its place."""
    order = request["send"]
    if order["policy"] == "rule":
        return "reject" if order["amount"] > 400 else "accept"
    # A trained model takes the place of this score
    score = 0.006 * order["amount"] + 2.0 * order["new_customer"] - 3.5
    return "reject" if 1 / (1 + math.exp(-score)) > 0.5 else "accept"
