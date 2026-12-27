"""The rules that form_yaml_fits.yaml and form_builder_fits.yaml call."""


# --8<-- [start:fee]
def shipping_fee(context, town, weight, member):
    """What an order pays for its delivery, in dollars."""
    if member == "gold":
        return 0
    if weight > 10:  # goes by truck
        return 25
    return 12 if town == "Perth" else 6


# --8<-- [end:fee]


def box_for(context, weight):
    """The box of a parcel."""
    return "small" if weight < 2 else "large"


def carrier_for(context, town, weight):
    """Who takes the parcel."""
    if weight > 10:
        return "truck"
    return "plane" if town == "Perth" else "van"


def days_for(context, town, weight):
    """The days until the parcel arrives."""
    return {"truck": 6, "plane": 2, "van": 1}[carrier_for(context, town, weight)]
