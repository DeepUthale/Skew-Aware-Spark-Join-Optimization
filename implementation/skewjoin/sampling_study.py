"""Measure the existing Bernoulli profiler against exact generated key counts.

This study measures estimation and detection, not join speed. The accompanying
policy sweep reports ideal logical-group loads, not actual partition/task loads.
All Spark execution is sequential. Completed evidence has a completion.json;
partial records remain available if execution fails.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import itertools
import json
import math
from pathlib import Path
import random
import statistics
import time

from .policy import allocate_splits


def _write_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False, default=str) + "\n")
    temporary.replace(path)


def _write_csv(path, records):
    if not records:
        Path(path).write_text("")
        return
    with Path(path).open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)


def accuracy_metrics(truth, estimates, target_rows):
    """Evaluate all actual keys, treating keys absent from the sample as zero.

    Precision is undefined (None) when there are no predicted hot keys; recall
    is undefined when no actual hot key exists. The strict threshold matches
    sample_frequencies. Weighted absolute relative error equals L1 error divided
    by the total true row count; it does not discard unsampled rare keys.
    """
    if not math.isfinite(target_rows) or target_rows <= 0:
        raise ValueError("target_rows must be finite and positive")
    if any(not isinstance(v, int) or isinstance(v, bool) or v <= 0 for v in truth.values()):
        raise ValueError("truth counts must be positive integers")
    if any(not math.isfinite(v) or v < 0 for v in estimates.values()):
        raise ValueError("estimates must be finite and nonnegative")
    if set(estimates) - set(truth):
        raise ValueError("estimated keys must exist in the exact truth")
    actual_hot = {k for k, count in truth.items() if count > target_rows}
    predicted_hot = {k for k, count in estimates.items() if count > target_rows}
    true_positives = len(actual_hot & predicted_hot)
    false_positives = len(predicted_hot - actual_hot)
    false_negatives = len(actual_hot - predicted_hot)
    errors = [estimates.get(k, 0.0) - count for k, count in truth.items()]
    relative_errors = [abs(estimates.get(k, 0.0) - count) / count for k, count in truth.items()]
    hot_errors = [abs(estimates.get(k, 0.0) - truth[k]) / truth[k] for k in actual_hot]
    total = sum(truth.values())
    return dict(
        true_rows=total,
        true_distinct_keys=len(truth),
        sampled_distinct_keys=sum(v > 0 for v in estimates.values()),
        entirely_missed_keys=sum(estimates.get(k, 0.0) == 0 for k in truth),
        actual_hot_keys=len(actual_hot),
        detected_hot_keys=len(predicted_hot),
        true_positive_hot_keys=true_positives,
        false_positive_hot_keys=false_positives,
        false_negative_hot_keys=false_negatives,
        hot_precision=true_positives / len(predicted_hot) if predicted_hot else None,
        hot_recall=true_positives / len(actual_hot) if actual_hot else None,
        mean_absolute_relative_error=statistics.mean(relative_errors) if truth else None,
        median_absolute_relative_error=statistics.median(relative_errors) if truth else None,
        weighted_absolute_relative_error=sum(abs(e) for e in errors) / total if total else None,
        signed_total_relative_error=sum(errors) / total if total else None,
        frequency_rmse_rows=math.sqrt(statistics.mean(e * e for e in errors)) if errors else None,
        hot_mean_absolute_relative_error=statistics.mean(hot_errors) if hot_errors else None,
        hot_max_absolute_relative_error=max(hot_errors) if hot_errors else None,
    )


def allocation_metrics(truth, estimates, target_rows, max_splits, replica_budget):
    """Compare sampled and exact-count policies under the same parameter limits.

    True count divided by allocated fanout is an idealized load, not an observed
    load. The oracle here only substitutes exact counts into the same heuristic;
    it is not a globally optimal allocation or a runtime prediction.
    """
    splits = allocate_splits(estimates, target_rows, max_splits, replica_budget)
    oracle = allocate_splits(truth, target_rows, max_splits, replica_budget)
    split_only = {key: count for key, count in splits.items() if count > 1}
    oracle_only = {key: count for key, count in oracle.items() if count > 1}
    actual_load = max((count / splits.get(key, 1) for key, count in truth.items()), default=0)
    oracle_load = max((count / oracle.get(key, 1) for key, count in truth.items()), default=0)
    return dict(
        target_rows=target_rows,
        max_splits=max_splits,
        replica_budget=replica_budget,
        salted_keys=len(split_only),
        extra_customer_rows=sum(count - 1 for count in split_only.values()),
        maximum_fanout=max(split_only.values(), default=1),
        estimated_max_logical_group_rows=max(
            (count / splits.get(key, 1) for key, count in estimates.items()), default=0),
        true_ideal_max_logical_group_rows=actual_load,
        exact_count_heuristic_ideal_max_group_rows=oracle_load,
        sampled_over_exact_count_ideal_load_ratio=actual_load / oracle_load if oracle_load else None,
        exact_count_extra_customer_rows=sum(count - 1 for count in oracle_only.values()),
        keys_with_different_fanout=sum(splits.get(key, 1) != oracle.get(key, 1) for key in truth),
    )


def summarize_accuracy(records):
    groups = {}
    for record in records:
        groups.setdefault((record["distribution"], record["fraction"]), []).append(record)
    summaries = []
    for (distribution, fraction), rows in sorted(groups.items()):
        tp = sum(r["true_positive_hot_keys"] for r in rows)
        fp = sum(r["false_positive_hot_keys"] for r in rows)
        fn = sum(r["false_negative_hot_keys"] for r in rows)
        summary = dict(
            distribution=distribution, fraction=fraction, observations=len(rows),
            dataset_seeds=len({r["dataset_seed"] for r in rows}),
            sample_seeds=len({r["sample_seed"] for r in rows}),
            true_positive_hot_keys=tp, false_positive_hot_keys=fp, false_negative_hot_keys=fn,
            micro_hot_precision=tp / (tp + fp) if tp + fp else None,
            micro_hot_recall=tp / (tp + fn) if tp + fn else None,
        )
        for name in ("weighted_absolute_relative_error", "mean_absolute_relative_error",
                     "hot_mean_absolute_relative_error", "hot_max_absolute_relative_error",
                     "signed_total_relative_error", "entirely_missed_keys"):
            values = [r[name] for r in rows if r[name] is not None]
            summary["mean_" + name] = statistics.mean(values) if values else None
            summary["max_" + name] = max(values) if values else None
        summaries.append(summary)
    return summaries


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--keys", type=int, default=5_000)
    parser.add_argument("--cores", type=int, default=2)
    parser.add_argument("--partitions", type=int, default=16)
    parser.add_argument("--scan-partition-bytes", type=int, default=4 * 2**20)
    parser.add_argument("--dataset-seeds", type=int, nargs="+", default=[42, 314, 2026])
    parser.add_argument("--sample-seeds", type=int, nargs="+", default=[11, 29, 47, 83, 131])
    parser.add_argument("--fractions", type=float, nargs="+", default=[.01, .05, .10, .20])
    parser.add_argument("--target-rows", type=float, default=100_000)
    parser.add_argument("--target-grid", type=float, nargs="+", default=[50_000, 100_000, 200_000])
    parser.add_argument("--split-grid", type=int, nargs="+", default=[2, 4, 8])
    parser.add_argument("--budget-grid", type=int, nargs="+", default=[0, 4, 16, 32])
    parser.add_argument("--hot-fraction", type=float, default=.4)
    parser.add_argument("--distributions", nargs="+", default=["uniform", "single_hot", "finite_zipf"],
                        choices=["uniform", "single_hot", "finite_zipf"])
    return parser


def validate_arguments(args):
    if min(args.rows, args.cores, args.partitions, args.scan_partition_bytes) < 1 or args.keys < 2:
        raise ValueError("positive sizes and at least two keys are required")
    if not math.isfinite(args.target_rows) or args.target_rows <= 0:
        raise ValueError("target rows must be positive and finite")
    if any(not math.isfinite(p) or not 0 < p <= 1 for p in args.fractions):
        raise ValueError("sampling fractions must be in (0, 1]")
    if any(not math.isfinite(t) or t <= 0 for t in args.target_grid):
        raise ValueError("target grid must contain positive finite numbers")
    if min(args.split_grid) < 1 or min(args.budget_grid) < 0:
        raise ValueError("split caps must be positive and replica budgets nonnegative")
    if not math.isfinite(args.hot_fraction) or not 0 <= args.hot_fraction <= 1:
        raise ValueError("hot fraction must be in [0, 1]")
    for name in ("fractions", "dataset_seeds", "sample_seeds", "target_grid", "split_grid", "budget_grid",
                 "distributions"):
        values = getattr(args, name)
        if len(values) != len(set(values)):
            raise ValueError(f"{name} must not contain duplicates")
    if any(not -(2**63) <= seed < 2**63 for seed in args.dataset_seeds + args.sample_seeds):
        raise ValueError("seeds must be signed 64-bit integers")


def main():
    parser = build_parser()
    args = parser.parse_args()
    try:
        validate_arguments(args)
    except ValueError as error:
        parser.error(str(error))
    out = args.output.resolve()
    if out.exists():
        parser.error("Choose a fresh output directory to preserve prior evidence")
    out.mkdir(parents=True)
    for folder in ("profiles", "truth"):
        (out / folder).mkdir()
    started = datetime.now(timezone.utc).isoformat()
    _write_json(out / "config.json", vars(args))
    source_dir = Path(__file__).resolve().parent
    _write_json(out / "source_hashes.json", {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(source_dir.glob("*.py"))})
    protocol = dict(
        started_utc=started,
        scope="Single-machine sampling accuracy and logical policy response; no join runtime comparison",
        data="Deterministic generated orders, scattered by order_id to Parquet before measurement",
        accuracy="Exact counts for every observed key; unsampled keys have estimate zero",
        hot_threshold="Strict greater-than target_rows, matching the implementation",
        undefined_metrics="Precision is null with no predicted positives; recall is null with no actual positives",
        correctness="One full-fraction profiler audit per dataset must equal exact counts and total rows",
        timing="Profile seconds are diagnostic only, not a controlled comparison of sampling speeds",
        policy="Full target/cap/budget grid on every sample; exact-count comparator is the same heuristic",
        load="Counts divided by fanout assume even logical splitting; no physical partition or task prediction",
        expected_profiles=len(args.dataset_seeds) * len(args.distributions) * len(args.fractions) * len(args.sample_seeds),
        expected_policy_rows=len(args.dataset_seeds) * len(args.distributions) * len(args.fractions)
            * len(args.sample_seeds) * len(args.target_grid) * len(args.split_grid) * len(args.budget_grid),
        config=vars(args),
    )
    _write_json(out / "protocol.json", protocol)

    from pyspark.sql import functions as F
    from .data import generate_dataset
    from .profiling import sample_frequencies
    from .runtime import create_spark, environment_record

    spark = create_spark(name="SkewJoinSamplingAccuracy", cores=args.cores,
                         partitions=args.partitions, event_dir=out / "event_logs")
    spark.conf.set("spark.sql.files.maxPartitionBytes", str(args.scan_partition_bytes))
    _write_json(out / "environment.json", environment_record(spark))
    records, policies, audits = [], [], []
    try:
        for dataset_seed, distribution in itertools.product(args.dataset_seeds, args.distributions):
            dataset_id = f"{distribution}__seed_{dataset_seed}"
            print(f"Sampling study: generating {dataset_id} ({args.rows:,} rows)", flush=True)
            orders, _ = generate_dataset(spark, rows=args.rows, key_count=args.keys,
                distribution=distribution, seed=dataset_seed, hot_fraction=args.hot_fraction,
                partitions=args.partitions)
            folder = out / "input" / dataset_id
            orders.repartition(args.partitions, F.col("order_id")).write.parquet(str(folder))
            orders = spark.read.parquet(str(folder))
            truth = {int(row["customer_id"]): int(row["count"])
                     for row in orders.groupBy("customer_id").count().collect()}
            if len(truth) > args.keys or sum(truth.values()) != args.rows:
                raise AssertionError("Generated dataset counts disagree with declared configuration")
            _write_json(out / "truth" / f"{dataset_id}.json", truth)
            audit_profile = sample_frequencies(orders, 1.0, args.sample_seeds[0], args.target_rows,
                                               max_candidates=args.keys)
            passed = (audit_profile.estimates == truth and audit_profile.sample_rows == args.rows)
            audits.append(dict(dataset_id=dataset_id, distribution=distribution,
                dataset_seed=dataset_seed, rows=sum(truth.values()), distinct_keys=len(truth),
                scan_partitions=orders.rdd.getNumPartitions(), full_sample_matches_truth=passed))
            _write_json(out / "dataset_audits.partial.json", audits)
            if not passed:
                raise AssertionError("Full-fraction profiling does not match exact key counts")
            trials = list(itertools.product(args.fractions, args.sample_seeds))
            random.Random(dataset_seed).shuffle(trials)
            for fraction, sample_seed in trials:
                trial_id = f"{dataset_id}__p_{fraction:g}__sample_{sample_seed}"
                spark.sparkContext.setJobGroup(trial_id, trial_id)
                start = time.perf_counter()
                profile = sample_frequencies(orders, fraction, sample_seed, args.target_rows,
                                             max_candidates=args.keys)
                elapsed = time.perf_counter() - start
                for prop in ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel"):
                    spark.sparkContext.setLocalProperty(prop, None)
                record = dict(trial_id=trial_id, distribution=distribution, dataset_seed=dataset_seed,
                    sample_seed=sample_seed, fraction=fraction, target_rows=args.target_rows,
                    sample_rows=profile.sample_rows, profile_seconds=elapsed,
                    **accuracy_metrics(truth, profile.estimates, args.target_rows))
                _write_json(out / "profiles" / f"{trial_id}.json", dict(
                    **record, estimates=profile.estimates, hot_estimates=profile.hot_estimates))
                records.append(record)
                _write_json(out / "accuracy_records.partial.json", records)
                for target, cap, budget in itertools.product(args.target_grid, args.split_grid, args.budget_grid):
                    policies.append(dict(trial_id=trial_id, distribution=distribution,
                        dataset_seed=dataset_seed, sample_seed=sample_seed, fraction=fraction,
                        **allocation_metrics(truth, profile.estimates, target, cap, budget)))
                print(f"  {trial_id}: sample={profile.sample_rows:,}; "
                      f"hot TP/FP/FN={record['true_positive_hot_keys']}/"
                      f"{record['false_positive_hot_keys']}/{record['false_negative_hot_keys']}", flush=True)
            _write_json(out / "policy_records.partial.json", policies)
        if len(records) != protocol["expected_profiles"] or len(policies) != protocol["expected_policy_rows"]:
            raise AssertionError("Completed evidence does not match the declared study grid")
        summary = summarize_accuracy(records)
        for filename, values in (("accuracy_records", records), ("accuracy_summary", summary),
                                 ("policy_records", policies), ("dataset_audits", audits)):
            _write_json(out / f"{filename}.json", values)
            _write_csv(out / f"{filename}.csv", values)
        _write_json(out / "verification.json", dict(
            passed=True, full_fraction_checks_passed=len(audits),
            expected_profiles=protocol["expected_profiles"], completed_profiles=len(records),
            expected_policy_rows=protocol["expected_policy_rows"], completed_policy_rows=len(policies)))
    finally:
        spark.stop()
    _write_json(out / "completion.json", dict(status="complete", started_utc=started,
        completed_utc=datetime.now(timezone.utc).isoformat(),
        scope=protocol["scope"], accuracy_profiles=len(records), policy_rows=len(policies)))
    print(f"Completed sampling study: {out}", flush=True)


if __name__ == "__main__":
    main()
