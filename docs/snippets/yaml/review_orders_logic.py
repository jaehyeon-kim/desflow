"""The reviewer of review_orders.yaml. A model or an agent takes its place."""


def review(request):
    """Rejects an order above 400."""
    return "reject" if request["send"]["amount"] > 400 else "accept"
