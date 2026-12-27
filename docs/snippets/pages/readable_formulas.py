"""What the courier charges for a parcel: the formulas of readable_formulas.yaml, with
one short line for each step. A builder task and a low-level process call the function."""


# --8<-- [start:formulas]
def courier_fee(length, width, height, weight):
    """The fee in dollars, for sizes in cm and a weight in kg."""
    # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
    size_weight = length * width * height / 5000
    # The courier charges for the larger of the two weights
    charged = max(weight, size_weight)
    # 1.20 for each kg, but at least 4 and at most 15
    return min(max(1.2 * charged, 4), 15)


# --8<-- [end:formulas]

print(courier_fee(length=50, width=40, height=20, weight=2.5))
