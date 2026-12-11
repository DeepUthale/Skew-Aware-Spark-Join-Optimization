"""Sample-based frequency profiling; this implementation does not use sketches."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, types as T

from .policy import _customer_key, _integer, _positive_number


@dataclass(frozen=True)
class Profile:
    estimates: dict[int, float]
    sample_rows: int
    hot_estimates: dict[int, float]


def sample_frequencies(
    orders: DataFrame,
    fraction: float,
    seed: int,
    target_rows: float,
    max_candidates: int = 10_000,
) -> Profile:
    """Estimate frequencies by Bernoulli sampling before grouping by key.

    ``sample_rows`` includes sampled rows whose customer ID is null; those keys
    are omitted from estimates because they cannot match an ordinary inner
    equijoin. If the number of sampled distinct keys (including a null group)
    exceeds ``max_candidates``, profiling fails explicitly. Collection is
    bounded to the cap plus one overflow-detection row. Sampling can miss hot
    keys and provides no no-false-negative guarantee.

    Estimates are sample counts divided by the sampling fraction, not by the
    realized sample size. ``hot_estimates`` uses a strict ``> target_rows``
    threshold. Callers must include the whole function in profiling/end-to-end
    timing. This is one Spark action; no extra full-sample count is needed.
    """
    fraction = _positive_number(fraction, "fraction")
    if fraction > 1:
        raise ValueError("fraction must be <= 1")
    target = _positive_number(target_rows, "target_rows")
    cap = _integer(max_candidates, "max_candidates", 1)
    # Spark's seed is a signed JVM long. Zero and negative seeds are valid.
    seed = _customer_key(seed)
    if "customer_id" not in orders.columns:
        raise ValueError("orders must contain customer_id")
    if not isinstance(orders.schema["customer_id"].dataType, T.LongType):
        raise ValueError("orders.customer_id must have LongType")
    candidates = (
        orders.select("customer_id")
        .sample(withReplacement=False, fraction=fraction, seed=seed)
        .groupBy("customer_id")
        .count()
        .limit(cap + 1)
        .collect()
    )
    if len(candidates) > cap:
        raise ValueError(f"sample has more than max_candidates={cap} distinct keys; increase the cap")
    sample_rows = sum(int(row["count"]) for row in candidates)
    estimates = dict(sorted(
        (int(row["customer_id"]), row["count"] / fraction)
        for row in candidates if row["customer_id"] is not None
    ))
    hot = {key: frequency for key, frequency in estimates.items() if frequency > target}
    return Profile(estimates=estimates, sample_rows=sample_rows, hot_estimates=hot)
