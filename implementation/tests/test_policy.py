"""Pure policy tests: budget, caps, and deterministic decisions."""

import math

import pytest

from skewjoin.policy import allocate_splits, fixed_splits


def test_allocate_budget_and_greedy_order():
    estimates = {1: 100.0, 2: 80.0, 3: 30.0, 4: 0.0}
    assert allocate_splits(estimates, 30, 8, 0) == {1: 1, 2: 1, 3: 1, 4: 1}
    assert allocate_splits(estimates, 30, 8, 3) == {1: 3, 2: 2, 3: 1, 4: 1}
    assert allocate_splits(estimates, 30, 8, 100) == {1: 4, 2: 3, 3: 1, 4: 1}
    assert allocate_splits(estimates, 30, 2, 100) == {1: 2, 2: 2, 3: 1, 4: 1}


def test_allocate_ties_and_budget_prefix_are_deterministic():
    estimates = {9: 90.0, 3: 90.0, 7: 15.0}
    reversed_estimates = dict(reversed(list(estimates.items())))
    assert allocate_splits(estimates, 20, 8, 1) == {3: 2, 7: 1, 9: 1}
    previous = {key: 1 for key in estimates}
    for budget in range(10):
        current = allocate_splits(estimates, 20, 8, budget)
        assert current == allocate_splits(reversed_estimates, 20, 8, budget)
        assert sum(factor - 1 for factor in current.values()) <= budget
        assert all(previous[key] <= current[key] <= 8 for key in estimates)
        assert sum(current[key] - previous[key] for key in estimates) <= 1
        previous = current


def test_empty_estimates_and_fixed_splits():
    assert allocate_splits({}, 100, 8, 10) == {}
    assert fixed_splits({5: 100.0, 1: 25.0}, 4) == {1: 4, 5: 4}
    assert fixed_splits({}, 1) == {}


@pytest.mark.parametrize("bad", [0, -1, math.nan, math.inf, True, "100"])
def test_invalid_target_rejected(bad):
    with pytest.raises(ValueError):
        allocate_splits({1: 100.0}, bad, 4, 10)


@pytest.mark.parametrize("bad", [-1, math.nan, math.inf, True, "100"])
def test_invalid_frequency_rejected(bad):
    with pytest.raises(ValueError):
        allocate_splits({1: bad}, 10, 4, 10)
    with pytest.raises(ValueError):
        fixed_splits({1: bad}, 4)


@pytest.mark.parametrize("bad", [0, -1, 1.5, math.inf, True])
def test_invalid_split_limits_rejected(bad):
    with pytest.raises(ValueError):
        allocate_splits({1: 100.0}, 10, bad, 10)
    with pytest.raises(ValueError):
        fixed_splits({1: 100.0}, bad)


@pytest.mark.parametrize("bad", [-1, 1.5, math.inf, True])
def test_invalid_budget_rejected(bad):
    with pytest.raises(ValueError):
        allocate_splits({1: 100.0}, 10, 4, bad)


@pytest.mark.parametrize("bad", [None, True, "1", 1.1, 2**63])
def test_invalid_customer_key_rejected(bad):
    with pytest.raises(ValueError):
        allocate_splits({bad: 100.0}, 10, 4, 10)
