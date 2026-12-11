# Skew-aware Spark join optimization

The bounded local course-project implementation and evaluation are complete.
The result is a reproducible study of sampling-based selective salting, including
negative performance results. It is not a claim of general cluster speedup.

## Final evidence

[Combined results](results/final_2026-11-30_summary/RESULTS.md) and
[machine-readable tables](results/final_2026-11-30_summary/aggregate.json).

- 180 automated tests passed, including a real AQE broadcast-conversion test.
- 1268 join executions including warmups; 951 measured executions.
- 405 measured primary trials across 3 sizes × 3 dataset seeds × 3 distributions × 5 methods.
- 120 full-dataset exact multiset comparisons passed.
- 180 sampling profiles, 9 full-fraction audits and 6,480 logical allocation cases.
- 105 unrestricted reference trials excluded from salting effectiveness comparisons.
- Adaptive was faster in 0 of 27 primary dataset-seed cases.
- Independent audits recheck raw plans, selections, metrics, samples, pairing and counts.

The frozen AQE profile is `defaults_coalesce`. The validation-selected fixed
factor is **1**. Factor 1 is explicitly a profiling-only/no-salting
control, not a positive split. All candidates greater than 1 remain in validation evidence.

## Run or demonstrate

From this `implementation` directory with the prepared local environment:

```sh
.venv/bin/python scripts/run.py pytest -q --tb=short
.venv/bin/python scripts/run.py skewjoin.final_study --smoke --output results/my_demo
.venv/bin/python scripts/run_final_suite.py --prefix results/my_final
MPLCONFIGDIR="$PWD/.runtime/matplotlib" .venv/bin/python scripts/summarize_final_suite.py --prefix results/my_final --output results/my_final_summary
```

The smoke command demonstrates execution, plan guards, heap collection and exact
correctness. Its timings are not performance evidence. Always choose fresh output
names. The suite runs Spark phases **sequentially** in separate Python/JVM processes.
`--resume-complete` retains only completed phases whose recorded source hashes still
match; incomplete directories are never overwritten. Avoid other CPU-intensive work
during performance trials.

To independently audit a completed phase without starting Spark:

```sh
.venv/bin/python scripts/audit_final_study.py results/my_final_main
.venv/bin/python scripts/audit_final_study.py results/my_final_sampling
```

### Install on another machine

Use Python 3.12 and Java 17. The archive excludes machine-specific virtual environments,
Java binaries and generated input Parquet. Source generators recreate all input data.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock.txt
export JAVA_HOME="/absolute/path/to/java17/home"
.venv/bin/python scripts/run.py pytest -q --tb=short
```

The launcher reads `.runtime/java_home.txt` only when JAVA_HOME is absent. Do not copy
an obsolete machine path. The verified runtime uses PySpark 3.5.6, Python 3.12.14 and
Java 17.0.21. Spark requires a loopback socket for its Python/JVM gateway.

## Declared experiment design

1. **AQE tuning:** six profiles × two validation seeds (1729,2718) × three distributions
   at 1M orders. One warmup and three measured repetitions. Select by equal-weight
   geometric mean of per-case medians.
2. **Fixed-factor tuning:** factors 1/2/4/8 on the same validation inputs with the chosen
   AQE configuration. Freeze both selections before held-out input generation.
3. **Primary:** 250K/1M/3M orders × seeds 42/314/2026 × uniform/single-hot/finite-Zipf.
   Ordinary AQE-off, tuned AQE, tuned fixed, adaptive and unrestricted AQE reference.
   One warmup and three measured trials per method/case; randomized method order.
4. **Sampling:** 1M rows, three dataset seeds, five independent sample seeds, fractions
   .01/.05/.10/.20; compare every key with exact ground truth. Full-fraction profiles
   must exactly recover true counts. Unsampled keys have zero estimated frequency.
5. **Parameters:** measured sampling rates .01/.05/.10 on two data seeds and three
   distributions. On hot/Zipf seed42, vary target 50K/100K/200K, cap 2/4/8, budget 0/4/32
   one at a time. Separately evaluate 6,480 logical allocation cases against exact counts.
6. **Resources:** 3M hot/Zipf seed42, three repetitions; fresh Python/JVM for each of
   (threads,heapGiB)=(2,2),(1,2),(4,2),(2,1). The actual JVM heap cap is verified.

Primary and resource targets are **10% of rows** (25K/100K/300K), keeping relative
split pressure consistent across scale. Original October experiments used 100K at 1M.
The fixed 5K-key customer dimension and 32-byte order payload stay unchanged. This is
a frozen global tuning transfer study, not per-condition optimal parameter selection.

The six AQE profiles pair coalescing on/off with default 256 MiB/64MiB/factor5,
small 2 MiB/1MiB/factor2, and medium 8 MiB/4MiB/factor3 thresholds/advisory/factors.
Small/medium profiles set parallelismFirst=false; the minimum partition size is 1 MiB.
The default profile retains runtime defaults. Force-skew optimization remains false.

## Join-strategy fairness and broadcast handling

All controlled profiles disable static/adaptive main-join broadcasts, set the adaptive
shuffled-hash threshold to 0, request MERGE, and verify the actual main join in both
initial and finalized plans. AQE/fixed/adaptive use identical settings and resources.
Fixed/adaptive use identical sample seeds and must produce identical hot-key estimates.
Pairing includes the complete case identity: size, seed, distribution, parameters,
resources and repetition. Unknown or mismatched plans fail closed.

`aqe_default` restores planner defaults, is reported separately and is always excluded
from effectiveness ratios. `planned_broadcast` differs from
`aqe_converted_to_broadcast`. Auxiliary broadcasts of the salt lookup do not change
main-join classification. Physical plans and every eligibility decision are saved.

## Algorithm and correctness

The profiler uses Bernoulli row sampling, groups sampled keys and estimates frequency
as sampled count/probability. It scans data and performs an aggregation; it is not
a streaming sketch. The driver collection cap is 10,000 sampled distinct keys and
overflow fails explicitly. A strict frequency>target test defines hot keys.

The adaptive heap-based greedy policy adds one group to the key with the largest
estimated rows/group until the target, cap 8 or budget 32 extra customer rows is reached.
The budget is in rows, not bytes. Four logical salts need not map to four Spark partitions.

Each order hashes order_id to one salt. Its unique customer row is copied for every
salt. Joining on customer_id and salt preserves exact multiplicities, including duplicate
orders. Supported scope is primary/foreign-key inner joins with a unique nonnull customer
key. It is not a general many-to-many or outer-join policy.

Generation, input scattering, dimension validation and exact bidirectional `exceptAll`
checks are outside timing. Every timing includes sampling, allocation, plan construction,
replication, join, full-row hash/count consumption and initial/final plan capture.
Fingerprints agree across all methods; exact checks cover the first measured allocation
of each salting method in every primary, parameter and resource case.

## Measurements and limits

- Primary tables use median of three per-dataset-seed timing medians; each seed has
  three timings. Ranges span seed medians, not confidence intervals.
- Java MemoryMXBean samples whole-local-JVM heap used bytes every 50 ms and at endpoints.
  Monitoring is identical across methods, without forced GC or overhead subtraction.
  It includes retained driver/executor objects and may miss brief peaks; it is not RSS,
  Python memory, exact peak, isolated allocation or a remote executor fleet measure.
- Raw Spark logs provide shuffle reads/writes, spills, task execution memory and task
  durations. Whole-trial task summaries mix profiling and execution stages; max/median
  is not a join-stage-only imbalance statistic. Executor runtime is not CPU time.
- Local threads are not nodes. Local shuffle traffic does not establish network-capacity
  benefits. Multi-node/network work was an optional stretch goal and remains future work.
- OS caching, query order, JIT and JVM state affect runtimes. Sensitivity studies have
  fewer data seeds than the primary study. Salting is not shown to be universally faster.

## Evidence organization

`final_2026-11-30_main`, `_sampling`, `_parameters`, and `_resource_*` contain completed
phase evidence. Each includes config/protocol, source hashes, environment and completion
markers. Join phases retain raw runs, plans, allocations, heap samples, event logs,
correctness checks, summary tables and paired comparisons. `*.partial.*` files alone
do not establish completion. Independent audit JSON files are adjacent to the phases.

`results/aqe_tuned_2026-10-27` is the preserved historical pilot; it used one held-out
dataset seed and an untuned fixed factor 4. Its conclusions are not substituted for the
new final measurements. Earlier scripts remain available for reproducing that protocol.

Primary references: [Spark 3.5.6 AQE](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html),
[SharesSkew](https://arxiv.org/abs/1512.03921), and
[Java 17 MemoryMXBean](https://docs.oracle.com/en/java/javase/17/docs/api/java.management/java/lang/management/MemoryMXBean.html).
