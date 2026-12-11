# Final local evaluation results

Frozen AQE profile: **defaults_coalesce**. Frozen fixed factor: **1**.
AQE and fixed-factor selection used 1M-row validation data (seeds1729,2718), then remained unchanged across all held-out sizes/resources.
Factor1, if selected, means profiling without key splitting. It is a no-salting control within the declared factor grid.

## Primary held-out results

Median of three per-dataset-seed timing medians. Each seed median uses three trials. Ranges span seed medians, not confidence intervals.

| Orders | Workload | AQE off (s) | Tuned AQE (s) | Tuned fixed (s) | Adaptive (s) | Adaptive/AQE runtime |
|---:|---|---:|---:|---:|---:|---:|
| 250,000 | Uniform | 0.228 | 0.204 | 0.288 | 0.303 | 1.48× |
| 250,000 | 40% hot key | 0.228 | 0.203 | 0.274 | 0.361 | 1.78× |
| 250,000 | Finite Zipf | 0.222 | 0.196 | 0.278 | 0.353 | 1.80× |
| 1,000,000 | Uniform | 0.430 | 0.428 | 0.531 | 0.518 | 1.21× |
| 1,000,000 | 40% hot key | 0.436 | 0.403 | 0.479 | 0.605 | 1.50× |
| 1,000,000 | Finite Zipf | 0.433 | 0.403 | 0.504 | 0.629 | 1.56× |
| 3,000,000 | Uniform | 1.054 | 1.064 | 1.357 | 1.301 | 1.22× |
| 3,000,000 | 40% hot key | 1.044 | 0.983 | 1.086 | 1.476 | 1.50× |
| 3,000,000 | Finite Zipf | 1.149 | 1.036 | 1.239 | 1.535 | 1.48× |

Ratios below1 mean adaptive was faster. Broadcast references never enter these numbers.

## Evidence counts

- total_executions: 1268
- measured_executions: 951
- primary_measured: 405
- primary_controlled: 324
- validation_measured: 180
- excluded_references: 105
- broadcast_transitions: {'planned_broadcast': 105}
- exact_multiset_checks: 120
- controlled_eligible: 846
- primary_skew_split_trials: 0
- validation_skew_split_trials: 48
- adaptive_faster_primary_seed_cases: 0
- adaptive_primary_seed_cases: 27

## Sampling accuracy

| Workload | Sample | Weighted absolute count error | Hot precision | Hot recall |
|---|---:|---:|---:|---:|
| Finite Zipf | 1% | 25.3% | 100% | 100% |
| Finite Zipf | 5% | 11.9% | 100% | 100% |
| Finite Zipf | 10% | 8.1% | 100% | 100% |
| Finite Zipf | 20% | 5.4% | 100% | 100% |
| 40% hot key | 1% | 43.5% | 100% | 100% |
| 40% hot key | 5% | 19.4% | 100% | 100% |
| 40% hot key | 10% | 13.5% | 100% | 100% |
| 40% hot key | 20% | 8.9% | 100% | 100% |
| Uniform | 1% | 55.1% | undefined | undefined |
| Uniform | 5% | 24.7% | undefined | undefined |
| Uniform | 10% | 17.0% | undefined | undefined |
| Uniform | 20% | 11.3% | undefined | undefined |

Error includes unsampled rare keys as zero estimates. Hot detection uses the strict100K threshold; uniform has no true/predicted hot keys. Perfect observed detection is not a guarantee near the threshold.

## Interpretation limits

- Single-machine local Spark; 1/2/4 execution threads are not cluster nodes.
- Fixed5K-key dimension and32-byte payload; outer/many-to-many joins are outside the implemented contract.
- Global tuning at1M/2threads/2GiB is transferred to other conditions, not reoptimized for each one.
- Whole-local-JVM sampled heap includes driver/executor state and retained objects;50ms polling may miss peaks. No forced GC.
- Task max/median pools profiling and execution stages. It is not isolated join-stage imbalance.
- Resource cases use one dataset seed and three timings; primary uses three seeds. Ranges are descriptive.
- Correctness checks are outside timing. Full-row hash/count consumption, profiling and plan inspection are inside timing.
- All declared local deliverables can be completed without demonstrating a speedup; multi-node/network studies remain optional.
