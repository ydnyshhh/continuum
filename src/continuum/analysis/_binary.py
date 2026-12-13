"""Shared finite-sample binary intervals."""

from functools import lru_cache
from math import comb, fsum, isfinite

from .models import ConfidenceInterval


def require_confidence(confidence: float) -> None:
    if not isfinite(confidence) or not 0.5 <= confidence <= 0.999:
        raise ValueError("confidence must lie in [0.5, 0.999]")


@lru_cache(maxsize=4096)
def binomial_bounds(successes: int, n: int, alpha: float) -> tuple[float, float]:
    """Equal-tailed Clopper–Pearson bounds using binomial-tail inversion."""

    def lower(count: int) -> float:
        if count == 0:
            return 0.0
        coefficients = tuple(comb(n, k) for k in range(count, n + 1))
        low, high = 0.0, 1.0
        for _ in range(55):
            p = (low + high) / 2
            tail = fsum(
                coefficient * p**k * (1 - p) ** (n - k)
                for k, coefficient in enumerate(coefficients, start=count)
            )
            if tail < alpha / 2:
                low = p
            else:
                high = p
        return low

    return lower(successes), 1 - lower(n - successes)


def difference_interval(
    a: tuple[int, int],
    b: tuple[int, int],
    confidence: float,
    contrasts: int,
    *,
    paired: bool,
) -> ConfidenceInterval:
    # Union-bound both marginal intervals for every reported contrast.
    alpha = (1 - confidence) / (2 * contrasts)
    lo_a, hi_a = binomial_bounds(*a, alpha)
    lo_b, hi_b = binomial_bounds(*b, alpha)
    return ConfidenceInterval(
        lower=lo_a - hi_b,
        upper=hi_a - lo_b,
        confidence=confidence,
        method="bonferroni_paired_win_loss" if paired else "bonferroni_binomial_difference",
    )
