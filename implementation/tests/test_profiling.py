"""Profile semantics, deterministic sampling, and bounded driver collection."""

import math

import pytest

from skewjoin.profiling import sample_frequencies


def test_full_sample_estimates_and_null_accounting(spark):
    orders = spark.createDataFrame([(1,), (1,), (1,), (2,), (None,)], "customer_id long")
    profile = sample_frequencies(orders, 1.0, 42, target_rows=1)
    assert profile.sample_rows == 5
    assert profile.estimates == {1: 3.0, 2: 1.0}
    assert profile.hot_estimates == {1: 3.0}


def test_sampling_is_repeatable_and_estimates_scale_sample_counts(spark):
    orders = spark.range(1000).selectExpr("CAST(id % 5 AS BIGINT) AS customer_id")
    first = sample_frequencies(orders, 0.25, 7, target_rows=150)
    second = sample_frequencies(orders, 0.25, 7, target_rows=150)
    assert first == second
    assert 0 < first.sample_rows < 1000
    assert sum(first.estimates.values()) == first.sample_rows / 0.25
    assert all(estimate * 0.25 == int(estimate * 0.25) for estimate in first.estimates.values())
    assert all(estimate > 150 for estimate in first.hot_estimates.values())


def test_empty_profile_and_candidate_cap(spark):
    empty = spark.createDataFrame([], "customer_id long")
    profile = sample_frequencies(empty, 0.5, -1, target_rows=10)
    assert profile.sample_rows == 0
    assert profile.estimates == profile.hot_estimates == {}
    orders = spark.createDataFrame([(1,), (2,), (None,)], "customer_id long")
    with pytest.raises(ValueError, match="max_candidates=2"):
        sample_frequencies(orders, 1.0, 42, target_rows=10, max_candidates=2)
    assert sample_frequencies(orders, 1.0, 42, 10, max_candidates=3).sample_rows == 3


@pytest.mark.parametrize("fraction", [0, -0.1, 1.1, math.nan, math.inf, True])
def test_invalid_sampling_fraction_rejected_before_spark(fraction):
    with pytest.raises(ValueError):
        sample_frequencies(None, fraction, 42, target_rows=10)


def test_invalid_profiler_limits_rejected_before_spark():
    with pytest.raises(ValueError):
        sample_frequencies(None, 0.5, 42, target_rows=math.nan)
    with pytest.raises(ValueError):
        sample_frequencies(None, 0.5, 42, target_rows=10, max_candidates=0)
    with pytest.raises(ValueError):
        sample_frequencies(None, 0.5, True, target_rows=10)
