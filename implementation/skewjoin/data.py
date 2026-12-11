"""Deterministic synthetic inputs for the laptop-scale Spark prototype.

Inputs should be generated once and saved before timing joins.  In particular,
``finite_zipf`` uses a Python inverse-CDF UDF during generation; its cost is not
part of the join algorithm.  It samples the finite distribution with weights
``(key + 1) ** -zipf_exponent``.  It does not clip an unbounded Zipf sample.

All random-looking values are functions of order ID and seed, so changing the
number of input partitions does not change the dataset.  Uniformity refers to
hash-based sampling rather than an exactly balanced count for every key.
"""

from __future__ import annotations

from bisect import bisect_right
import math
from numbers import Integral, Real

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType


_DISTRIBUTIONS = {"uniform", "single_hot", "finite_zipf"}
_UNIT_BUCKETS = 1 << 53


def _integer(name: str, value: int, minimum: int, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, Integral):
        raise ValueError(f"{name} must be an integer")
    value = int(value)
    if value < minimum or (maximum is not None and value > maximum):
        upper = f" and <= {maximum}" if maximum is not None else ""
        raise ValueError(f"{name} must be >= {minimum}{upper}")
    return value


def _finite_real(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, Real):
        raise ValueError(f"{name} must be a finite number")
    value = float(value)
    if not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number")
    return value


def generate_dataset(
    spark: SparkSession,
    rows: int = 300_000,
    key_count: int = 5_000,
    distribution: str = "single_hot",
    seed: int = 42,
    hot_fraction: float = 0.4,
    zipf_exponent: float = 1.2,
    payload_bytes: int = 32,
    partitions: int = 8,
) -> tuple[DataFrame, DataFrame]:
    """Return ``(orders, customers)`` without executing any Spark actions.

    ``orders`` has long ``order_id``, ``customer_id`` and ``amount_cents``
    columns plus an ASCII string ``payload`` of exactly ``payload_bytes`` bytes.
    ``customers`` contains every key in ``[0, key_count)`` exactly once, with a
    non-null string ``segment``.  Thus every order has one matching customer.

    For ``single_hot``, exactly ``floor(rows * hot_fraction)`` orders have key
    zero.  The remaining orders sample only keys 1 through ``key_count - 1``.
    This fixes the designated hot-key count, not necessarily the identity of
    the largest key for very small requested hot fractions.  For one available
    key, ``single_hot`` therefore requires ``hot_fraction=1``.

    ``finite_zipf`` uses an inverse CDF normalized over exactly ``key_count``
    keys.  As with ordinary pseudorandom sampling, floating-point arithmetic
    and the finite 53-bit random grid impose numerical precision limits.
    """
    rows = _integer("rows", rows, 1, (1 << 63) - 1)
    key_count = _integer("key_count", key_count, 1, (1 << 31) - 1)
    seed = _integer("seed", seed, -(1 << 63), (1 << 63) - 1)
    payload_bytes = _integer("payload_bytes", payload_bytes, 0, (1 << 31) - 1)
    partitions = _integer("partitions", partitions, 1, (1 << 31) - 1)
    if not isinstance(distribution, str) or distribution not in _DISTRIBUTIONS:
        raise ValueError(f"distribution must be one of {sorted(_DISTRIBUTIONS)}")
    hot_fraction = _finite_real("hot_fraction", hot_fraction)
    zipf_exponent = _finite_real("zipf_exponent", zipf_exponent)
    if not 0 <= hot_fraction <= 1:
        raise ValueError("hot_fraction must be between 0 and 1")
    if zipf_exponent <= 0:
        raise ValueError("zipf_exponent must be positive")
    if distribution == "single_hot" and key_count == 1 and hot_fraction != 1:
        raise ValueError("single_hot with key_count=1 requires hot_fraction=1")

    orders = spark.range(rows, numPartitions=partitions).withColumnRenamed("id", "order_id")
    key_hash = F.xxhash64(F.col("order_id"), F.lit(seed), F.lit("customer_key"))
    if distribution == "uniform":
        customer_id = F.pmod(key_hash, F.lit(key_count))
    elif distribution == "single_hot":
        hot_rows = math.floor(rows * hot_fraction)
        tail_id = F.pmod(key_hash, F.lit(max(key_count - 1, 1))) + 1
        customer_id = F.when(F.col("order_id") < hot_rows, F.lit(0)).otherwise(tail_id)
    else:
        weights = [(key + 1) ** -zipf_exponent for key in range(key_count)]
        normalizer = math.fsum(weights)
        cdf = []
        cumulative = 0.0
        for weight in weights:
            cumulative += weight / normalizer
            cdf.append(cumulative)
        cdf[-1] = 1.0

        def inverse_cdf(bucket: int) -> int:
            return min(bisect_right(cdf, bucket / _UNIT_BUCKETS), key_count - 1)

        zipf_key = F.udf(inverse_cdf, LongType())
        customer_id = zipf_key(F.pmod(key_hash, F.lit(_UNIT_BUCKETS)))

    amount = F.pmod(
        F.xxhash64(F.col("order_id"), F.lit(seed), F.lit("amount")), F.lit(100_000)
    ) + 1
    if payload_bytes:
        digest = F.sha2(
            F.concat_ws(":", F.col("order_id").cast("string"), F.lit(str(seed)), F.lit("payload")),
            256,
        )
        payload = F.substring(F.repeat(digest, math.ceil(payload_bytes / 64)), 1, payload_bytes)
    else:
        payload = F.lit("")
    orders = orders.select(
        "order_id",
        customer_id.cast("long").alias("customer_id"),
        amount.cast("long").alias("amount_cents"),
        payload.alias("payload"),
    )
    customers = spark.range(key_count, numPartitions=partitions).select(
        F.col("id").alias("customer_id"),
        F.concat(F.lit("segment_"), F.pmod(F.col("id"), F.lit(8)).cast("string")).alias("segment"),
    )
    return orders, customers


def summarize_dataset(orders: DataFrame) -> dict[str, int | float]:
    """Compute actual key counts; this Spark action belongs outside join timings.

    ``hot_fraction`` is the measured largest-key fraction.  ``key_zero_rows``
    separately audits the deliberately hot key in ``single_hot`` inputs.
    Empty frames have zero fractions.  Null keys are reported explicitly and
    excluded from the count of distinct non-null keys.
    """
    counts = orders.groupBy("customer_id").count()
    summary = counts.agg(
        F.sum("count").alias("rows"),
        F.count("customer_id").alias("distinct_keys"),
        F.max("count").alias("max_key_rows"),
        F.sum(F.when(F.col("customer_id") == 0, F.col("count")).otherwise(0)).alias("key_zero_rows"),
        F.sum(F.when(F.col("customer_id").isNull(), F.col("count")).otherwise(0)).alias("null_key_rows"),
    ).first()
    result = {
        name: int(summary[name] or 0)
        for name in ("rows", "distinct_keys", "max_key_rows", "key_zero_rows", "null_key_rows")
    }
    result["hot_fraction"] = result["max_key_rows"] / result["rows"] if result["rows"] else 0.0
    return result
