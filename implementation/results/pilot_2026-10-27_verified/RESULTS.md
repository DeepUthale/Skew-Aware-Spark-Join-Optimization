# Initial local pilot results

300,000 orders and 5,000 unique customers per case; local[2]; 8 shuffle partitions.
One warmup per method/case, then 3 measured trials. Sampling is included in time.

| Method | Uniform seconds | One key holds 40% seconds | Finite Zipf 1.2 seconds |
|---|---:|---:|---:|
| AQE off | 0.134 (0.133–0.159) | 0.134 (0.129–0.136) | 0.127 (0.125–0.142) |
| AQE on | 0.148 (0.140–0.174) | 0.165 (0.120–0.173) | 0.127 (0.122–0.140) |
| Fixed salting | 0.188 (0.173–0.214) | 0.255 (0.248–0.272) | 0.235 (0.235–0.242) |
| Adaptive salting | 0.205 (0.202–0.213) | 0.247 (0.245–0.276) | 0.243 (0.237–0.278) |
| Default planner | 0.086 (0.079–0.101) | 0.084 (0.073–0.086) | 0.065 (0.065–0.066) |

Each entry is median (minimum–maximum), not a confidence interval.

The first four methods force a sort-merge main join and disable coalescing; the default-planner reference restores broadcast and coalescing defaults.
Default-planner runs with broadcast: 12. Runs with AQE skew splitting: 0.
This pilot establishes a working pipeline; timing comparisons apply only to this experiment.

## Checks and interpretation

- 45 measured executions and 15 warmups completed.
- Exact multiset checks passed: 6/6.
- Observed output row counts: [300000]. Matching checksums supplement exact comparisons.
- Repetition count, job duration, filesystem caches, and one machine limit conclusions.
- Group-level task statistics mix stages. No join-straggler or multi-node-network claim is made.

- Uniform: adaptive/AQE median runtime ratio 1.38; fastest median Default planner; adaptive maximum fanouts [1, 1, 1].
- One key holds 40%: adaptive/AQE median runtime ratio 1.49; fastest median Default planner; adaptive maximum fanouts [4, 5, 5].
- Finite Zipf 1.2: adaptive/AQE median runtime ratio 1.92; fastest median Default planner; adaptive maximum fanouts [3, 3, 3].

## Single hot key diagnostics

| Method | Median sample seconds | Median shuffle write MiB | Extra customer rows |
|---|---:|---:|---|
| AQE off | 0.000 | 12.989 | 0, 0, 0 |
| AQE on | 0.000 | 12.989 | 0, 0, 0 |
| Fixed salting | 0.041 | 13.502 | 3, 3, 3 |
| Adaptive salting | 0.049 | 13.486 | 3, 4, 4 |
| Default planner | 0.000 | 0.000 | 0, 0, 0 |

Shuffle totals include all successful tasks in the timed job group, including profiling. They are local shuffle I/O, not network traffic.

## Next experiment

Increase data and dimension sizes; tune AQE thresholds and a fixed-factor baseline on separate validation workloads; verify AQE skew splitting in the final plan. Add a measured no-salting decision rule, and evaluate join-stage task distributions and replica-byte costs.
