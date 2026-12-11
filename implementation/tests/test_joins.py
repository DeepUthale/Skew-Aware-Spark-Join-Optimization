"""Exact multiset correctness, including duplicated orders and nulls."""

import pytest

from skewjoin.joins import OUTPUT_COLUMNS, ordinary_join, salted_join, validate_dimension


ORDER_SCHEMA = "order_id long, customer_id long, amount_cents long, payload string"
DIMENSION_SCHEMA = "customer_id long, segment string"


def assert_same_multiset(actual, expected):
    assert actual.columns == expected.columns == OUTPUT_COLUMNS
    assert actual.exceptAll(expected).count() == 0
    assert expected.exceptAll(actual).count() == 0


def test_salted_join_preserves_duplicates_and_inner_semantics(spark):
    orders = spark.createDataFrame(
        [(10, 1, 200, "same"), (10, 1, 200, "same"),
         (11, 1, 300, "next"), (12, 2, 400, None),
         (13, 99, 500, "unmatched"), (14, None, 600, "null key"),
         (None, 1, None, "null order ID")], ORDER_SCHEMA,
    )
    customers = spark.createDataFrame([(1, "A"), (2, None), (3, "unused")], DIMENSION_SCHEMA)
    validate_dimension(customers)
    expected = spark.createDataFrame(
        [(10, 1, 200, "same", "A"), (10, 1, 200, "same", "A"),
         (11, 1, 300, "next", "A"), (12, 2, 400, None, None),
         (None, 1, None, "null order ID", "A")],
        ORDER_SCHEMA + ", segment string",
    )
    assert_same_multiset(ordinary_join(orders, customers), expected)
    actual = salted_join(orders, customers, {1: 4, 2: 2, 99: 3, 3: 4})
    assert_same_multiset(actual, expected)
    assert "SortMergeJoin" in actual._jdf.queryExecution().executedPlan().toString()


def test_unsplit_and_empty_inputs_keep_canonical_schema(spark):
    customers = spark.createDataFrame([(1, "A")], DIMENSION_SCHEMA)
    orders = spark.createDataFrame([(1, 1, 20, "x")], ORDER_SCHEMA)
    expected = ordinary_join(orders, customers, force_merge=False)
    assert_same_multiset(salted_join(orders, customers, {}, force_merge=False), expected)
    empty = spark.createDataFrame([], ORDER_SCHEMA)
    result = salted_join(empty, customers, {1: 4})
    assert result.columns == OUTPUT_COLUMNS
    assert result.count() == 0


@pytest.mark.parametrize("rows", [[(1, "A"), (1, "B")], [(None, "A")]])
def test_dimension_validation_rejects_invalid_keys(spark, rows):
    with pytest.raises(ValueError):
        validate_dimension(spark.createDataFrame(rows, DIMENSION_SCHEMA))


def test_dimension_validation_rejects_wrong_schema(spark):
    with pytest.raises(ValueError, match="LongType"):
        validate_dimension(spark.createDataFrame([("1", "A")], "customer_id string, segment string"))


@pytest.mark.parametrize("splits", [{1: 0}, {1: -1}, {1: 2.5}, {1: True}, {1: 2**31}, {None: 2}])
def test_invalid_split_specification_rejected_before_spark(splits):
    with pytest.raises(ValueError):
        salted_join(None, None, splits)
