"""Test a Model: tests of a Python function that a blueprint calls, without a run.

Needs review_policy_logic.py beside it. Run it with: pytest test_review.py
"""

import pytest
from review_policy_logic import review


# --8<-- [start:function]
@pytest.mark.parametrize(
    "policy, amount, expected",
    [("rule", 400, "accept"), ("rule", 401, "reject"), ("model", 401, "accept")],
)
def test_the_answer_for_an_order(policy, amount, expected):
    order = {"policy": policy, "amount": amount, "new_customer": 0}
    assert review({"send": order}) == expected


# --8<-- [end:function]
