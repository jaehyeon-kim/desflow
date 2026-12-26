"""The rule that form_yaml_fits.yaml calls for one field."""


# --8<-- [start:fee]
def shipping_fee(context, town, weight, member):
    """What an order pays for its delivery, in dollars."""
    if member == "gold":
        return 0
    if weight > 10:  # goes by truck
        return 25
    return 12 if town == "Perth" else 6


# --8<-- [end:fee]
