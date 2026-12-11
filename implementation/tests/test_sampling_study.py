"""Pure tests for study metrics: these do not create a Spark session."""

import math

import pytest

from skewjoin.sampling_study import (
    accuracy_metrics, allocation_metrics, build_parser, summarize_accuracy, validate_arguments,
)


def test_missing_keys_are_included_and_strict_hot_threshold_is_used():
    result = accuracy_metrics({0: 100, 1: 10, 2: 5}, {0: 80.0, 1: 20.0}, 10)
    assert result["actual_hot_keys"] == 1
    assert result["detected_hot_keys"] == 2
    assert result["hot_precision"] == .5
    assert result["hot_recall"] == 1
    assert result["entirely_missed_keys"] == 1
    assert result["weighted_absolute_relative_error"] == pytest.approx(35 / 115)
    assert result["mean_absolute_relative_error"] == pytest.approx((.2 + 1 + 1) / 3)
    assert result["frequency_rmse_rows"] == pytest.approx(math.sqrt((400 + 100 + 25) / 3))
    assert result["signed_total_relative_error"] == pytest.approx(-15 / 115)


def test_undefined_classification_metrics_are_not_reported_as_success():
    uniform = accuracy_metrics({0: 10, 1: 10}, {0: 10, 1: 10}, 100)
    assert uniform["hot_precision"] is None and uniform["hot_recall"] is None
    missed = accuracy_metrics({0: 100}, {}, 50)
    assert missed["hot_precision"] is None and missed["hot_recall"] == 0
    assert missed["false_negative_hot_keys"] == 1
    false_alarm = accuracy_metrics({0: 10}, {0: 100}, 50)
    assert false_alarm["hot_precision"] == 0 and false_alarm["hot_recall"] is None


def test_full_fraction_has_zero_errors_and_empty_truth_is_defined():
    exact = accuracy_metrics({0: 100, 1: 10}, {0: 100, 1: 10}, 50)
    assert exact["weighted_absolute_relative_error"] == 0
    assert exact["hot_mean_absolute_relative_error"] == 0
    assert exact["hot_precision"] == exact["hot_recall"] == 1
    empty = accuracy_metrics({}, {}, 50)
    assert empty["true_rows"] == 0
    assert empty["weighted_absolute_relative_error"] is None


@pytest.mark.parametrize("truth,estimates,target", [
    ({0: 10}, {1: 1}, 5), ({0: 0}, {}, 5), ({0: 1.5}, {}, 5),
    ({0: 10}, {0: math.nan}, 5), ({0: 10}, {0: -1}, 5), ({0: 10}, {}, 0),
])
def test_invalid_accuracy_inputs_are_rejected(truth, estimates, target):
    with pytest.raises(ValueError):
        accuracy_metrics(truth, estimates, target)


def test_policy_response_uses_exact_truth_for_load_and_accounts_for_budget():
    result = allocation_metrics({0: 400, 1: 80}, {0: 200, 1: 80}, 100, 8, 32)
    assert result["maximum_fanout"] == 2
    assert result["extra_customer_rows"] == 1
    assert result["estimated_max_logical_group_rows"] == 100
    assert result["true_ideal_max_logical_group_rows"] == 200
    assert result["exact_count_heuristic_ideal_max_group_rows"] == 100
    assert result["sampled_over_exact_count_ideal_load_ratio"] == 2
    assert result["exact_count_extra_customer_rows"] == 3
    assert result["keys_with_different_fanout"] == 1
    constrained = allocation_metrics({0: 400}, {0: 400}, 100, 8, 1)
    assert constrained["maximum_fanout"] == 2
    assert constrained["extra_customer_rows"] == 1


def test_missed_hot_key_retains_unsplit_load_in_policy_analysis():
    result = allocation_metrics({0: 400, 1: 10}, {1: 10}, 100, 8, 32)
    assert result["true_ideal_max_logical_group_rows"] == 400
    assert result["salted_keys"] == result["extra_customer_rows"] == 0
    assert result["sampled_over_exact_count_ideal_load_ratio"] == 4


def test_summary_uses_pooled_detection_counts_and_keeps_no_hot_undefined():
    rows = [dict(distribution="single_hot", fraction=.1, dataset_seed=i, sample_seed=11,
                 **accuracy_metrics({0: 100}, {0: count}, 50)) for i, count in enumerate([100, 20])]
    summary = summarize_accuracy(rows)[0]
    assert summary["observations"] == summary["dataset_seeds"] == 2
    assert summary["micro_hot_recall"] == .5
    assert summary["micro_hot_precision"] == 1
    assert summary["mean_hot_mean_absolute_relative_error"] == .4
    no_hot = dict(distribution="uniform", fraction=.1, dataset_seed=0, sample_seed=11,
                  **accuracy_metrics({0: 10}, {0: 10}, 50))
    assert summarize_accuracy([no_hot])[0]["micro_hot_recall"] is None


@pytest.mark.parametrize("options", [
    ["--fractions", "0"], ["--fractions", "nan"], ["--fractions", ".1", ".1"],
    ["--target-grid", "0"], ["--split-grid", "0"], ["--budget-grid", "-1"],
    ["--dataset-seeds", "42", "42"], ["--hot-fraction", "1.1"],
])
def test_invalid_study_arguments_fail_before_starting_spark(options):
    args = build_parser().parse_args(["--output", "unused", *options])
    with pytest.raises(ValueError):
        validate_arguments(args)


def test_default_study_grid_is_valid_and_declares_three_independent_datasets():
    args = build_parser().parse_args(["--output", "unused"])
    validate_arguments(args)
    assert args.dataset_seeds == [42, 314, 2026]
    assert len(args.distributions) * len(args.dataset_seeds) * len(args.fractions) * len(args.sample_seeds) == 180
