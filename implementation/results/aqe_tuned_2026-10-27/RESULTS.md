# AQE feedback implementation and measured results

Selected AQE profile: **defaults_coalesce**. Tuning uses seed 1729; held-out tests use seed 42.
Each dataset has 1,000,000 orders and 5,000 customers; local[2], 16 initial shuffle partitions.

## AQE tuning

The six profiles were declared before measurements. Each was tested with one warmup and 5 randomized measured repetitions per validation workload. The winner minimizes the equal-weight geometric mean of workload median runtimes. Normalizing each workload by its default-profile median gives the same ordering.
The selected profile was frozen before generating test-seed workloads and reused unchanged for AQE, fixed salting, and adaptive salting. This is tuning over a bounded grid, not an optimality claim.

| Profile | Uniform | 40% hot key | Finite Zipf 1.2 | Geometric mean seconds | Eligible |
|---|---:|---:|---:|---:|---|
| defaults_coalesce | 0.400 | 0.370 | 0.362 | 0.377 | True |
| defaults_no_coalesce | 0.388 | 0.393 | 0.392 | 0.391 | True |
| small_coalesce | 0.399 | 0.404 | 0.398 | 0.400 | True |
| small_no_coalesce | 0.391 | 0.407 | 0.414 | 0.404 | True |
| medium_coalesce | 0.388 | 0.376 | 0.383 | 0.383 | True |
| medium_no_coalesce | 0.387 | 0.390 | 0.387 | 0.388 | True |

## Held-out matched sort-merge comparison

All rows below require initial and final main sort-merge joins, valid final AQE state, and matching declared configuration. The tiny salting-map lookup broadcasts do not change the main join strategy. Sampling and plan inspection are included in runtime.

| Method | Uniform | 40% hot key | Finite Zipf 1.2 |
|---|---:|---:|---:|
| AQE off | 0.387 (0.377–0.406; n=5) | 0.411 (0.394–0.444; n=5) | 0.406 (0.394–0.415; n=5) |
| Tuned AQE | 0.396 (0.392–0.405; n=5) | 0.368 (0.363–0.376; n=5) | 0.373 (0.360–0.402; n=5) |
| Fixed salting | 0.489 (0.472–0.504; n=5) | 0.556 (0.549–0.586; n=5) | 0.563 (0.547–0.566; n=5) |
| Adaptive salting | 0.503 (0.472–0.516; n=5) | 0.604 (0.564–0.613; n=5) | 0.597 (0.585–0.605; n=5) |

Entries are median seconds (observed minimum–maximum; eligible repetitions). Ranges are not confidence intervals.

| Workload | Salting method | Matched pairs | AQE median / salting median |
|---|---|---:|---:|
| Uniform | Fixed salting | 5 | 0.809 |
| Uniform | Adaptive salting | 5 | 0.787 |
| 40% hot key | Fixed salting | 5 | 0.662 |
| 40% hot key | Adaptive salting | 5 | 0.610 |
| Finite Zipf 1.2 | Fixed salting | 5 | 0.663 |
| Finite Zipf 1.2 | Adaptive salting | 5 | 0.625 |

Ratios above 1 mean salting was faster. Ratios use only repetitions with eligible, identically configured AQE and salting runs. Broadcast references never enter them.

## Broadcast diagnostics excluded from effectiveness comparisons

| Workload | Initial main join | Final main join | Transition | Median seconds | Measured trials |
|---|---|---|---|---:|---:|
| Uniform | broadcast_hash | broadcast_hash | planned_broadcast | 0.134 | 5 |
| 40% hot key | broadcast_hash | broadcast_hash | planned_broadcast | 0.130 | 5 |
| Finite Zipf 1.2 | broadcast_hash | broadcast_hash | planned_broadcast | 0.127 | 5 |

These reference timings document planner behavior only. They are not evidence that salting is better or worse. A planned broadcast is explicitly different from an AQE conversion after execution begins.

## Validation and limitations

- Validation: 90 measured runs and 18 warmups.
- Held-out tests: 75 measured runs and 15 warmups.
- Exact dataset checks: 6/6 passed.
- Held-out main broadcast runs excluded: 15.
- Measured AQE skew-split runs in tuning: 40.
- Measured AQE skew-split runs in held-out controlled methods: 0.
- Single-machine measurements do not establish distributed-network benefits. Candidate selection is limited to the declared grid and validation seed.
- Fixed salting factor remains predeclared. Larger dimensions, broader tuning seeds and workload shifts remain future experiments.
- Runtime variability includes sampling seeds, JVM behavior and filesystem cache effects. Grouped task metrics mix phases.

Evidence: protocol.json, tuning_runs.csv, tuning_selection.json, runs.csv, summary.json, dataset_audits.json, correctness.json, plans/, allocations/, and event_logs/.
