"""Independent references for the deterministic Assignment 2 fixtures."""

import json
import math
import statistics
from decimal import Decimal, getcontext
from fractions import Fraction


def irregular_xirr():
    getcontext().prec = 58
    low, high = Decimal("-.9999"), Decimal(2)
    for _ in range(210):
        rate = (low + high) / 2
        value = (
            -100_000
            + Decimal(17_500) / (1 + rate) ** (Decimal(182) / 365)
            + Decimal(90_000) / (1 + rate) ** (Decimal(460) / 365)
        )
        if value > 0:
            low = rate
        else:
            high = rate
    return (low + high) / 2


def expected():
    losses = range(1, 101)
    distribution = statistics.NormalDist(statistics.mean(losses), statistics.stdev(losses))
    normal_var = distribution.inv_cdf(0.95)
    normal_es = (
        distribution.mean
        + distribution.stdev**2 * distribution.pdf(normal_var) / 0.05
    )
    portfolio = [Fraction(-1, 10), Fraction(0), Fraction(1, 10), Fraction(2, 10)]
    return {
        "irregular_xirr_actual_365": str(irregular_xirr()),
        "two_annual_roots": ["0.1", "0.2"],
        "twr_growth": str(Fraction(11, 10) * Fraction(11, 10) - 1),
        "modified_dietz": str(Fraction(17_600 - 10_000 - 5_000, 10_000 + 2_500)),
        "population_variance": str(statistics.pvariance(portfolio)),
        "sample_variance": str(statistics.variance(portfolio)),
        "sample_covariance": str(statistics.variance(portfolio) / 2),
        "historical_var": 95,
        "historical_es": statistics.mean(range(96, 101)),
        "normal_var": normal_var,
        "normal_es": normal_es,
        "linked_active_return": str(Fraction(104, 100)**2 - Fraction(105, 100)**2),
        "bullet_yield": str(Fraction(105, 100) - 1),
        "bullet_dv01": str(Fraction(1, 105)),
        "bullet_convexity": str(Fraction(2) / Fraction(105, 100)**2),
        "short_put_minor": -(1000 - 925) * 2 * 25,
        "holding_concentration_hhi": str(Fraction(6, 10)**2 + Fraction(4, 10)**2),
        "scenario_economic_after": math.prod([100.0, 2.0, 0.85]),
    }


if __name__ == "__main__":
    print(json.dumps(expected(), indent=2, sort_keys=True))
