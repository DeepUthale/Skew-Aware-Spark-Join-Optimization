"""Simple, reproducible split-allocation policies for a key/foreign-key join.

These policies are experimental heuristics, not a new algorithm or a runtime
cost model. A split budget counts additional dimension rows, assuming exactly
one dimension row per customer key. It does not measure bytes or Spark tasks.
"""

from __future__ import annotations

import heapq
import math
from numbers import Integral, Real
from typing import Mapping


def _positive_number(value: float, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, Real):
        raise ValueError(f"{name} must be a finite positive number")
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number")
    return value


def _integer(value: int, name: str, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, Integral) or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    return int(value)


def _customer_key(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, Integral):
        raise ValueError("customer keys must be signed 64-bit integers")
    value = int(value)
    if not -(2**63) <= value < 2**63:
        raise ValueError("customer keys must be signed 64-bit integers")
    return value


def _validated_estimates(estimates: Mapping[int, float]) -> dict[int, float]:
    if not isinstance(estimates, Mapping):
        raise ValueError("estimates must map customer keys to frequencies")
    result: dict[int, float] = {}
    for key, value in estimates.items():
        key = _customer_key(key)
        if isinstance(value, bool) or not isinstance(value, Real):
            raise ValueError("frequency estimates must be finite nonnegative numbers")
        frequency = float(value)
        if not math.isfinite(frequency) or frequency < 0:
            raise ValueError("frequency estimates must be finite nonnegative numbers")
        result[key] = frequency
    return dict(sorted(result.items()))


def allocate_splits(
    estimates: dict[int, float],
    target_rows: float,
    max_splits: int,
    max_extra_rows: int,
) -> dict[int, int]:
    """Greedily split the eligible key with the largest estimated group size.

    Every key starts with one group. A key is eligible while its estimated
    frequency divided by its current group count exceeds ``target_rows`` and
    its split count is below ``max_splits``. Each increment spends one extra
    dimension row from ``max_extra_rows``. Ties use the smaller customer ID.

    Estimated group size assumes roughly uniform hashing of order IDs. It is
    neither an exact group-size bound nor a prediction of physical task load:
    multiple salted groups can hash to the same Spark partition.
    """
    frequencies = _validated_estimates(estimates)
    target = _positive_number(target_rows, "target_rows")
    limit = _integer(max_splits, "max_splits", 1)
    budget = _integer(max_extra_rows, "max_extra_rows", 0)
    splits = {key: 1 for key in frequencies}
    pending = [
        (-frequency, key)
        for key, frequency in frequencies.items()
        if frequency > target and limit > 1
    ]
    heapq.heapify(pending)
    while pending and budget:
        _, key = heapq.heappop(pending)
        splits[key] += 1
        budget -= 1
        group_size = frequencies[key] / splits[key]
        if splits[key] < limit and group_size > target:
            heapq.heappush(pending, (-group_size, key))
    return splits


def fixed_splits(hot_estimates: dict[int, float], factor: int) -> dict[int, int]:
    """Give every supplied hot key the same validated split count."""
    frequencies = _validated_estimates(hot_estimates)
    factor = _integer(factor, "factor", 1)
    return {key: factor for key in frequencies}
