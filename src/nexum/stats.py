"""EMA baseline + z-score for burst detection. Pure functions over (mean, var, n) tuples."""

from __future__ import annotations

import math


def zscore_update(
    mean: float, var: float, n: int, x: float, alpha: float
) -> tuple[float, float, float, int]:
    """Score x against the current baseline, then fold x into it.

    Returns (z, new_mean, new_var, new_n). Callers decide how many observations (n)
    the baseline needs before trusting z.
    """
    if n == 0:
        return 0.0, x, 0.0, 1
    # ponytail: std floor of sqrt(max(mean,1)) — Poisson-ish noise floor so a
    # dead-constant baseline can't make z blow up or divide by zero.
    std = max(math.sqrt(var), math.sqrt(max(mean, 1.0)))
    z = (x - mean) / std
    diff = x - mean
    incr = alpha * diff
    new_mean = mean + incr
    new_var = (1 - alpha) * (var + diff * incr)
    return z, new_mean, new_var, n + 1
