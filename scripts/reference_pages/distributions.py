"""The Distributions page, and its sections the skill also uses."""

from typing import Dict, Iterable, List

# One example per family, in the units a blueprint uses. The code does not know a
# typical value, so these are written here; every number below them is computed.
EXAMPLES: Dict[str, Dict[str, object]] = {
    "exponential": {"rate": 0.5},
    "normal": {"mean": 3.0, "std": 0.5},
    "lognormal": {"mean": 4.0, "std": 3.0},
    "truncated_normal": {"mean": 1.0, "std": 1.0, "low": 0.0},
    "poisson": {"mean": 3.0},
    "geometric": {"p": 0.25},
    "constant": {"value": 1.5},
    "uniform": {"low": 1.0, "high": 2.0},
    "triangular": {"low": 1.0, "mode": 1.25, "high": 2.25},
    "gamma": {"shape": 9.0, "scale": 0.1667},
    "weibull": {"shape": 1.5, "scale": 3600.0},
    "empirical": {"values": [1.2, 1.5, 1.5, 2.1, 3.0]},
}

# A parameter that may stand in the place of another
INSTEAD = {"exponential": {"rate": "mean"}}

# How to get the parameters of a family from what a reader knows, or how it draws
NOTES: Dict[str, str] = {
    "lognormal": "`mean` and `std` are those of the times that are drawn, not those of "
    "their logarithm.",
    "triangular": "The mean is (low + mode + high) / 3.",
    "geometric": "The mean is 1 / p.",
    "gamma": "From a mean and a standard deviation: shape = (mean / std)², and "
    "scale = std² / mean.",
    "weibull": "The mean is scale × Γ(1 + 1 / shape), with Γ the gamma function, "
    "`math.gamma` in Python.",
    "empirical": "With `edges` and `counts`, a draw picks a bin by its count, and then a "
    "time in it, each equally likely.",
}


def _parameters(name: str, parameters: Iterable[str]) -> str:
    """The parameters of a family, each with the one that may stand in its place."""
    instead = INSTEAD.get(name, {})
    return ", ".join(
        f"`{p}` or `{instead[p]}`" if p in instead else f"`{p}`" for p in parameters
    )


def _number(value: float) -> str:
    return f"{value:.4g}"


def distributions_page() -> str:
    """The Distributions reference page, as Markdown."""
    from desflow.models.distributions import TIME_LIST_PARAMETERS, TIME_PARAMETERS

    lines: List[str] = [
        "# Distributions",
        "",
        "Every distribution family desflow can draw from, generated from the registry of "
        "distributions in the code. [Arrivals and Services](../build-a-model/when-things-happen/arrivals-and-services.md) "
        "explains how a draw works, and how each family is seeded and changed live.",
        "",
        "Each family lists its parameters, the rules they must follow, and the registry "
        "path of each parameter that can change during a run. The mean and the variance "
        "are computed by the family's own functions for "
        "the example given. In a blueprint, a time-valued parameter "
        f"({', '.join(f'`{p}`' for p in TIME_PARAMETERS + TIME_LIST_PARAMETERS)}) also takes "
        "a duration such as `5 min`. The builder takes them too. A low-level "
        "`DistributionConfig` takes seconds only.",
        "",
    ]
    lines += distribution_sections()
    return "\n".join(lines) + "\n"


def distribution_sections() -> List[str]:
    """The family table and one section per family, as lines of Markdown.

    The Distributions page and the skill's `references/distributions.md` both use
    these lines.
    """
    from desflow.models.distributions import DISTRIBUTIONS
    from desflow.models.params import DistributionConfig

    lines: List[str] = [
        "| Family | Parameters | Live paths |",
        "|---|---|---|",
    ]
    for name, family in DISTRIBUTIONS.items():
        live = ", ".join(f"`.{p}`" for p in family.live) or "none"
        params = _parameters(name, family.parameters)
        lines.append(f"| [`{name}`](#{name}) | {params} | {live} |")
    for name, family in DISTRIBUTIONS.items():
        example = EXAMPLES[name]
        config = DistributionConfig(dist=name, **example)  # type: ignore[arg-type]
        yaml_line = ", ".join(
            f"{key}: {value}" for key, value in {"dist": name, **example}.items()
        ).replace("'", "")
        defaults = ", ".join(f"`{k}` {v:g}" for k, v in family.defaults.items())
        lines += [
            "",
            f"## {name}",
            "",
            family.summary,
            "",
            "| | |",
            "|---|---|",
            f"| `dist` | `{name}` |",
            f"| Parameters | {_parameters(name, family.parameters)} |",
            f"| Defaults | {defaults or 'none'} |",
            f"| Rules | {family.rules} |",
            "| Registry paths | "
            + (
                ", ".join(f"`<sim_id>.service.<name>.{p}`" for p in family.live)
                + " (and `.arrival.` for an arrival)"
                if family.live
                else "none: the lists are taken at load"
            )
            + " |",
            f"| Uses a random number | {'yes' if family.random else 'no'} |",
            "",
            f"For the example `{{{yaml_line}}}`: mean {_number(family.mean(config))} and "
            f"variance {_number(family.variance(config))}.",
        ]
        if name in NOTES:
            lines += ["", NOTES[name]]
    return lines
