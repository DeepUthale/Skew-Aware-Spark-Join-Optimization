"""Small correctness checks; the shared Spark fixture is supplied by conftest."""

import math

import pytest
from pyspark.sql import functions as F

from skewjoin.data import generate_dataset, summarize_dataset


@pytest.mark.parametrize("distribution", ["uniform", "single_hot", "finite_zipf"])
def test_dataset_contract(spark, distribution):
    orders, customers = generate_dataset(
        spark, rows=240, key_count=12, distribution=distribution, payload_bytes=70, partitions=2
    )
    assert orders.dtypes == [
        ("order_id", "bigint"), ("customer_id", "bigint"),
        ("amount_cents", "bigint"), ("payload", "string"),
    ]
    assert customers.dtypes == [("customer_id", "bigint"), ("segment", "string")]
    actual = orders.orderBy("order_id").collect()
    customer_rows = customers.orderBy("customer_id").collect()
    assert len(actual) == 240
    assert [row.order_id for row in actual] == list(range(240))
    assert [row.customer_id for row in customer_rows] == list(range(12))
    assert all(row.segment is not None for row in customer_rows)
    assert all(0 <= row.customer_id < 12 for row in actual)
    assert all(1 <= row.amount_cents <= 100_000 for row in actual)
    assert all(len(row.payload.encode("ascii")) == 70 for row in actual)


@pytest.mark.parametrize("distribution", ["uniform", "single_hot", "finite_zipf"])
def test_seed_and_partition_independence(spark, distribution):
    def values(seed, partitions):
        orders, _ = generate_dataset(
            spark, rows=120, key_count=9, distribution=distribution,
            seed=seed, partitions=partitions,
        )
        return orders.orderBy("order_id").collect()

    reference = values(17, 1)
    assert reference == values(17, 3)
    changed = values(18, 1)
    assert [row.customer_id for row in reference] != [row.customer_id for row in changed]


@pytest.mark.parametrize("fraction", [0.0, 0.4, 1.0])
def test_single_hot_has_exact_designated_count(spark, fraction):
    orders, _ = generate_dataset(
        spark, rows=103, key_count=7, distribution="single_hot",
        hot_fraction=fraction, payload_bytes=0, partitions=2,
    )
    summary = summarize_dataset(orders)
    assert summary["rows"] == 103
    assert summary["key_zero_rows"] == math.floor(103 * fraction)
    assert summary["null_key_rows"] == 0
    if fraction == 0.4:
        assert summary["max_key_rows"] == 41
        assert summary["hot_fraction"] == pytest.approx(41 / 103)


def test_finite_zipf_matches_truncated_distribution(spark):
    key_count, exponent, rows = 7, 1.2, 12_000
    orders, _ = generate_dataset(
        spark, rows=rows, key_count=key_count, distribution="finite_zipf",
        zipf_exponent=exponent, partitions=2,
    )
    observed = {row.customer_id: row["count"] for row in orders.groupBy("customer_id").count().collect()}
    normalizer = sum((key + 1) ** -exponent for key in range(key_count))
    assert set(observed) == set(range(key_count))
    for key in range(key_count):
        expected = (key + 1) ** -exponent / normalizer
        assert observed[key] / rows == pytest.approx(expected, abs=0.015)


def test_uniform_counts_and_empty_summary(spark):
    orders, _ = generate_dataset(
        spark, rows=10_000, key_count=10, distribution="uniform", partitions=2
    )
    summary = summarize_dataset(orders)
    assert summary["rows"] == 10_000
    assert summary["distinct_keys"] == 10
    assert 0.1 <= summary["hot_fraction"] < 0.12
    assert summary["null_key_rows"] == 0
    assert summarize_dataset(orders.where(F.lit(False))) == {
        "rows": 0, "distinct_keys": 0, "max_key_rows": 0,
        "key_zero_rows": 0, "null_key_rows": 0, "hot_fraction": 0.0,
    }


@pytest.mark.parametrize("kwargs", [
    {"rows": 0}, {"rows": 1.5}, {"rows": True},
    {"key_count": 0}, {"partitions": 0}, {"payload_bytes": -1},
    {"seed": 2**63}, {"seed": 1.5},
    {"distribution": "clipped_zipf"}, {"distribution": None},
    {"hot_fraction": -0.1}, {"hot_fraction": 1.1}, {"hot_fraction": float("nan")},
    {"zipf_exponent": 0}, {"zipf_exponent": float("inf")},
    {"key_count": 1, "distribution": "single_hot", "hot_fraction": 0.4},
])
def test_invalid_parameters_rejected_before_spark_actions(spark, kwargs):
    with pytest.raises(ValueError):
        generate_dataset(spark, **kwargs)
