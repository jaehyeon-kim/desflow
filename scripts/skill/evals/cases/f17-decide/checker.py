"""The fraud checker of the claims team. Their system calls `check` for each claim."""


def check(claim: dict) -> str:
    """Approves a claim up to its limit, and refers any other to a person."""
    return "approve" if claim["amount"] <= claim["limit"] else "refer"
