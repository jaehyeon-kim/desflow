"""Python for check_digit.yaml."""


def with_check_digit(context, number):
    """The number with the last digit of the sum of its digits behind it."""
    total = sum(int(digit) for digit in str(number))
    return f"{number}-{total % 10}"
