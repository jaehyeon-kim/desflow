"""Three expressions that desflow refuses, with the message of each.

Run it with: python refused_expressions.py
"""

from desflow import Expression

# --8<-- [start:refused]
for text in ("payload.total @ 2", "x > 1", "open('orders.csv')"):
    try:
        Expression(text)
    except ValueError as error:
        print(error)
# --8<-- [end:refused]
