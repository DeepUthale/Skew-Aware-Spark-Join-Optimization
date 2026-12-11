# Saved experiment audit

The standard-library audit in scripts/audit_run.py passed. It recomputes candidate scores and paired ratios; checks distinct validation/test seeds, frozen selection before test jobs, matched configurations and plan-record eligibility; and verifies raw Spark task/job lifecycles and grouped resource totals. It does not rerun the benchmark.

- status: passed
- groups: 198
- validation_measured: 90
- test_measured: 75
- test_matched: 60
- test_broadcast_excluded: 15
- task_count: 10808
- grouped_task_count: 9444
- ungrouped_task_count: 1364
- jobs: 978
- failed_tasks: 0
- orphan_tasks: 0
- source_hashes_match: True
- validation_only_selection: True
- identical_aqe_and_salting_settings: True
- exact_checks_passed: 6

The main comparison excludes broadcast references. Main sort-merge eligibility is checked from saved record fields and both raw plan files are retained. The plan parser is separately tested, including an actual AQE broadcast conversion. Timing remains a local bounded-grid experiment; no global-optimality or distributed-speedup conclusion follows.
