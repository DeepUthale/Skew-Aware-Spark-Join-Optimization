"""Exact inner joins with optional selective salting for unique dimensions."""

from __future__ import annotations

from collections.abc import Mapping

from pyspark.sql import DataFrame, functions as F, types as T

from .policy import _customer_key, _integer


OUTPUT_COLUMNS = ["order_id", "customer_id", "amount_cents", "payload", "segment"]
ORDER_COLUMNS = OUTPUT_COLUMNS[:-1]
DIMENSION_COLUMNS = ["customer_id", "segment"]


def validate_dimension(customers: DataFrame) -> None:
    """Check the dimension contract once, outside benchmark timing.

    A dimension must contain a LongType customer_id and a StringType segment.
    Customer IDs must be unique and nonnull; nullable segment values are valid.
    Join functions deliberately do not run these extra validation actions.
    """
    fields = {field.name: field.dataType for field in customers.schema.fields}
    if not isinstance(fields.get("customer_id"), T.LongType):
        raise ValueError("customers.customer_id must have LongType")
    if not isinstance(fields.get("segment"), T.StringType):
        raise ValueError("customers.segment must have StringType")
    if customers.where(F.col("customer_id").isNull()).limit(1).count():
        raise ValueError("customers.customer_id must not contain nulls")
    if customers.groupBy("customer_id").count().where(F.col("count") > 1).limit(1).count():
        raise ValueError("customers.customer_id must be unique")


def ordinary_join(
    orders: DataFrame, customers: DataFrame, force_merge: bool = True
) -> DataFrame:
    """Return the canonical exact inner-join result, preserving duplicate rows.

    Call ``validate_dimension`` once before benchmarking either join method.
    A merge hint requests a shuffle sort-merge join for controlled comparisons;
    the benchmark must also inspect Spark's executed physical plan.
    """
    left = orders.select(*ORDER_COLUMNS)
    right = customers.select(*DIMENSION_COLUMNS)
    if force_merge:
        left, right = left.hint("merge"), right.hint("merge")
    return left.join(right, on="customer_id", how="inner").select(*OUTPUT_COLUMNS)


def salted_join(
    orders: DataFrame,
    customers: DataFrame,
    splits: dict[int, int],
    force_merge: bool = True,
) -> DataFrame:
    """Split selected keys deterministically without approximating join results.

    Each order receives exactly one salt using xxhash64(order_id), including
    duplicate order rows. Its matching dimension row is copied for each salt.
    Unspecified keys use one group. Null and unmatched keys retain normal inner
    join behavior. The small split-lookup joins are intentionally broadcast;
    ``force_merge`` applies to the main order/customer join only.

    The unique, nonnull dimension contract must be validated by the caller
    outside timing. No driver collection of order or dimension rows occurs.
    """
    if not isinstance(splits, Mapping):
        raise ValueError("splits must map customer keys to integer split counts")
    selected = []
    for key, factor in splits.items():
        key = _customer_key(key)
        factor = _integer(factor, "split count", 1)
        if factor > 2**31 - 1:
            raise ValueError("split count must fit a signed 32-bit integer")
        if factor > 1:
            selected.append((key, factor))
    if not selected:
        return ordinary_join(orders, customers, force_merge=force_merge)
    lookup_schema = T.StructType(
        [T.StructField("customer_id", T.LongType(), False),
         T.StructField("_split_count", T.IntegerType(), False)]
    )
    lookup = orders.sparkSession.createDataFrame(sorted(selected), lookup_schema)

    left = (
        orders.select(*ORDER_COLUMNS)
        .join(F.broadcast(lookup), on="customer_id", how="left")
        .withColumn("_split_count", F.coalesce(F.col("_split_count"), F.lit(1)))
        .withColumn("_salt", F.pmod(F.xxhash64("order_id"), F.col("_split_count")).cast("int"))
        .drop("_split_count")
    )
    right = (
        customers.select(*DIMENSION_COLUMNS)
        .join(F.broadcast(lookup), on="customer_id", how="left")
        .withColumn("_split_count", F.coalesce(F.col("_split_count"), F.lit(1)))
        .withColumn("_salt", F.explode(F.sequence(F.lit(0), F.col("_split_count") - 1)))
        .drop("_split_count")
    )
    if force_merge:
        left, right = left.hint("merge"), right.hint("merge")
    return left.join(right, on=["customer_id", "_salt"], how="inner").select(*OUTPUT_COLUMNS)
