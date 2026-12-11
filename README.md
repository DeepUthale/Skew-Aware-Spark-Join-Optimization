# Skew-Aware Join Optimization in Apache Spark

Course project for **AMS 560.01 / CSE 542.01, Big Data Systems, Algorithms and Networks (Fall 2026, Stony Brook University)**, Group 6.

This repository contains a PySpark implementation of **sampling-based selective salting** for inner equijoins, together with a controlled benchmark against Spark Adaptive Query Execution (AQE). The module samples the large table, estimates each join key's frequency, flags hot keys, and gives each hot key its own number of salted splits under a per-key cap and a shared replication budget. Matching dimension rows are copied once per salt, so the join output is **exact**, including duplicate counts.

> **Result (negative, stated explicitly):** in the completed single-machine study, adaptive salting **did not** beat tuned AQE. It took **1.21–1.80×** the AQE runtime across nine size/workload summaries and was faster in **0 of 27** primary dataset-seed comparisons. All 120 exact-result checks passed, and hot-key detection was 100% in all 120 skewed sampling profiles. Multi-node and network experiments were **not completed** (see [Scope and unfinished work](#scope-and-unfinished-work)).

---

## 1. Repository and frozen version

| Item | Value |
|---|---|
| Repository | https://github.com/DeepUthale/Skew-Aware-Spark-Join-Optimization |
| Frozen (submitted) commit | `a2ef2641742318b07b6a30b244368271b902327f` |
| Later commits | Documentation only (README and `docs/`); no source, test or evidence changes |
| Final evidence | `implementation/results/final_2026-11-30_*` (completed November 30, 2026) |
| Final report | `docs/final_report.pdf` |
| Slides and script | `docs/presentation.pptx`, `docs/presentation_script.txt` |
| Commit history | The project was built between September and November 2026 and uploaded here in one commit on December 10, 2026. The Git history shows only the uploader and does not reflect who wrote what. See [Ownership](#52-ownership). |

To check out exactly the evaluated code:

```sh
git clone https://github.com/DeepUthale/Skew-Aware-Spark-Join-Optimization.git
cd Skew-Aware-Spark-Join-Optimization
git checkout a2ef2641742318b07b6a30b244368271b902327f
```

### Repository layout

| Path | Contents |
|---|---|
| `implementation/skewjoin/` | Library: data generation, profiling, allocation policy, joins, plan guards, metrics, heap monitor, study drivers |
| `implementation/tests/` | 12 pytest files plus a shared `conftest.py` (unit tests and Spark integration tests) |
| `implementation/scripts/` | Launcher, sequential suite runner, summarizer and independent auditors |
| `implementation/results/final_2026-11-30_*` | Final evidence per phase: configs, source hashes, runs, physical plans, allocations, heap traces, correctness results |
| `implementation/results/final_2026-11-30_summary/` | Final tables (`RESULTS.md`, `aggregate.json`, `primary.csv`) and figures |
| `implementation/results/` (other dated folders) | October pilots and smoke runs, kept as history only; superseded by the final phases |
| `docs/` | Final report, presentation, presentation script and `evidence_manifest.json` (SHA-256 hashes) |

---

## 2. Architecture and execution path

### 2.1 Library modules (`implementation/skewjoin/`)

| Module | Role |
|---|---|
| `data.py` | `generate_dataset` builds seeded `orders` (order_id, customer_id, amount_cents, 32-byte payload) and `customers` (5,000 unique keys, segment). Distributions: `uniform`, `single_hot` (exactly 40% of orders on key 0) and `finite_zipf` (exponent 1.2 over 5,000 keys). Values depend only on order ID and seed. |
| `profiling.py` | `sample_frequencies` does Bernoulli sampling → `groupBy(customer_id).count()` → collect (capped at 10,000 distinct keys). Estimate = sampled count / p. Hot key = estimate strictly greater than the target. |
| `policy.py` | `allocate_splits` is a heap-based greedy policy: it repeatedly adds a group to the key with the largest estimated rows per group while that value exceeds the target, the key is below the cap (default 8) and the extra-row budget (default 32) remains. `fixed_splits` gives every hot key the same factor. |
| `joins.py` | `validate_dimension` checks a unique, non-null `LongType` key once, outside timing. `ordinary_join` is the baseline. `salted_join` assigns each order `pmod(xxhash64(order_id), splits)`, copies each matching customer row with `explode(sequence(0, splits-1))`, and joins on `(customer_id, _salt)`. A small split-count lookup is broadcast; the main join keeps a MERGE hint. |
| `plans.py` | Captures initial and final physical plans; classifies the main join strategy and any broadcast conversion; marks trials ineligible if the plan is unknown or mismatched. |
| `tuning.py` | Defines the six AQE profiles (coalescing on/off × default, small and medium skew thresholds) and selection by geometric mean. |
| `runtime.py` | Creates the local Spark session (threads, heap, 16 shuffle partitions, event logs) and records the environment. |
| `heap_monitor.py` | Samples JVM heap use through Java `MemoryMXBean` every 50 ms during each timed trial. |
| `metrics.py` | Parses Spark event logs for shuffle read/write, spill, peak execution memory and task-duration summaries. |
| `final_study.py` | Main experiment driver (phases `main`, `parameters`, `resource`; `--smoke` for a short demo). |
| `sampling_study.py` | Sampling-accuracy study against exact key counts. |
| `benchmark.py`, `analyze.py` | Earlier benchmark harness and summary/plot helpers (used by the October pilots). |

### 2.2 What happens in one timed trial (`final_study.py`, `Study.trial`)

```
configure_method(AQE profile)                      # identical settings for aqe / fixed / adaptive
start timer + heap monitor
  if method in {fixed, adaptive}:
      profile  = sample_frequencies(orders, p, seed, target)        # profiling.py
      splits   = fixed_splits(hot, factor)                          # policy.py
               | allocate_splits(hot, target, cap, budget)
      joined   = salted_join(orders, customers, splits, MERGE)      # joins.py
  else:
      joined   = ordinary_join(orders, customers, MERGE)
  digest, initial_plan, final_plan = consume_all_columns(joined)   # hash + count of every output row
stop timer + heap monitor
classify plans (plans.py) → mark eligible only if the main join is sort-merge in both plans
save run record, plans, allocation and heap trace
```

Timed: sampling, allocation, plan construction, replication, the join, full-output hash/count and plan capture. Not timed: data generation, dimension validation, warmups, audits and exact-result checks.

### 2.3 Whole-study execution path

```
scripts/run_final_suite.py --prefix results/X
 ├─ X_sampling    : python -m skewjoin.sampling_study       (180 sampling profiles vs exact counts)
 ├─ X_main        : python -m skewjoin.final_study           (AQE + fixed-factor tuning on validation
 │                                                            seeds, freeze selection.json, then the
 │                                                            held-out primary study)
 ├─ X_parameters  : final_study --phase parameters --selection X_main/selection.json
 └─ X_resource_c{1,2,4}_h{1,2} : final_study --phase resource --cores N --heap-gb M
       (each phase runs in a fresh Python/JVM process, sequentially)
scripts/summarize_final_suite.py --prefix results/X --output results/X_summary
scripts/audit_final_study.py results/X_main ...   (independent re-check, no Spark)
```

Each case block runs one warmup and three measured repetitions in a seeded random method order. It checks that all methods produce the same output fingerprint, then runs two-way `exceptAll` exact checks for the fixed and adaptive joins. A phase is complete only when it writes `completion.json`. `source_hashes.json` records the source it ran.

---

## 3. Environment and dependencies

| Component | Version used for the recorded results |
|---|---|
| Python | 3.12.14 (3.12 required) |
| Java | OpenJDK 17.0.21 (Temurin); Java 17 required |
| Apache Spark / PySpark | 3.5.6 (local mode) |
| pytest | 8.x |
| matplotlib | 3.9+ (figures only) |
| OS / hardware | macOS on Apple Silicon (arm64), 10 logical CPUs; Spark `local[2]`, 2 GiB driver heap, 16 shuffle partitions by default |

- `implementation/requirements.txt` lists the direct dependencies (`pyspark==3.5.6`, `pytest`, `matplotlib`).
- `implementation/requirements.lock.txt` pins the exact versions used.
- No input data needs to be downloaded: all datasets are generated from seeds by `data.py`.
- Spark needs a local loopback socket for its Python/JVM gateway.
- Virtual environments, Java binaries, generated Parquet inputs and raw event logs are not committed (see `.gitignore`).

---

## 4. Reproduction procedure

All commands run from `implementation/`.

### 4.1 Install

```sh
cd implementation
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock.txt
export JAVA_HOME="/absolute/path/to/your/java17/home"   # set to your own JDK 17
```

`scripts/run.py` sets up the Java and Python environment and then runs `python -m <module>` from `implementation/`.

### 4.2 Run the tests (about 10 seconds)

```sh
.venv/bin/python scripts/run.py pytest -q --tb=short
```

Expected: `180 passed` (recorded result: `results/test-results-final-2026-11-30.xml`).

### 4.3 Quick demonstration

```sh
.venv/bin/python scripts/run.py skewjoin.final_study --smoke --output results/my_demo
```

This runs a small case end to end and checks plan guards, heap collection and exact correctness. Its timings are **not** performance evidence.

### 4.4 Full experiment suite (long; avoid other CPU-heavy work while it runs)

```sh
.venv/bin/python scripts/run_final_suite.py --prefix results/my_final
MPLCONFIGDIR="$PWD/.runtime/matplotlib" .venv/bin/python scripts/summarize_final_suite.py \
    --prefix results/my_final --output results/my_final_summary
```

Always use a fresh prefix; existing evidence directories are never overwritten. `--resume-complete` keeps only completed phases whose source hashes still match.

### 4.5 Where each report figure and table comes from

Table and section numbers refer to the final report (`docs/final_report.pdf`); its Table 5 gives the same map.

| Report item | Produced by | Saved evidence |
|---|---|---|
| Table 6 and Figure 2 (primary comparison) | `summarize_final_suite.py` over the `_main` phase | `final_2026-11-30_summary/RESULTS.md`, `primary.csv`, `primary_runtime.png` |
| Table 7 and §8.2 (sampling accuracy) | `sampling_study` (`_sampling` phase) + summarizer | `final_2026-11-30_sampling/`, `summary/sampling_error.png`, `aggregate.json → sampling_accuracy` |
| Table 8 and §8.3 (sampling rate, policy ablation) | `final_study --phase parameters` | `final_2026-11-30_parameters/summary.csv`, `aggregate.json → sampling_rate, policy_runtime` |
| Table 9 (resources and heap) | `final_study --phase resource` (four settings) | `final_2026-11-30_resource_*`, `summary/resource_runtime.png`, `aggregate.json → resource` |
| §7 baseline selection (AQE profile, fixed factor) | `final_study` tuning stage (`_main`) | `final_2026-11-30_main/selection.json`, `aggregate.json → selection` |
| §8 evidence counts (951 measured, 120 exact checks) | summarizer | `aggregate.json → counts` |

Timings will differ on other hardware; the protocol, selections and correctness checks are reproducible.

### 4.6 Independent audit without Spark

```sh
.venv/bin/python scripts/audit_final_study.py results/final_2026-11-30_main
.venv/bin/python scripts/audit_final_study.py results/final_2026-11-30_sampling
```

The auditor recomputes selections, pairing, summaries, allocations and sampling accuracy from the saved records. The full raw-event audit also needs the original Spark event logs, which are not committed because of their size and are available from the authors on request. The derived metrics used in the report (`event_metrics.json` in each phase) are included.

---

## 5. Verification and ownership

### 5.1 Verification evidence

| Check | Result | Where |
|---|---|---|
| Automated tests | 180 / 180 passed (November 30, 2026) | `results/test-results-final-2026-11-30.xml`, `results/final_tests_console.log` |
| Exact multiset checks (two-way `exceptAll`, full datasets) | 120 / 120 passed | `final_2026-11-30_*/correctness.json` |
| Output fingerprint (row count + checksum) identical across methods | All cases | `runs.json` per phase |
| Join-strategy guard (sort-merge in initial and final plan) | Enforced; 105 planned-broadcast references excluded from ratios | `plans/`, `aggregate.json → counts` |
| Independent audits | Passed for every final phase | `results/final_*_independent_audit.json` |
| Source integrity | 111 source-hash entries across 8 final phases; SHA-256 manifest | `source_hashes.json`, `docs/evidence_manifest.json` |
| Measured executions | 951 measured (1,268 including warmups) | `aggregate.json → counts` |

### 5.2 Ownership

Each member led one workstream. For each one, the lists below give the code, the tests, the saved evidence and the parts of the final report (`docs/final_report.pdf`) that come from it.

#### Bala Ramya Gudivaka: sampling and analysis
- **Code:** `profiling.py` (Bernoulli sampling, frequency estimates, hot-key threshold, driver collection cap) and `sampling_study.py` (accuracy study against exact key counts, policy-response analysis).
- **Tests:** `test_profiling.py`, `test_sampling_study.py`. These cover repeatable sampling, null-key accounting, the candidate cap, the strict hot threshold, zero error at full fraction and pooled detection counts.
- **Evidence:** `results/final_2026-11-30_sampling/` with 180 accuracy profiles and 6,480 policy-response cases.
- **Report:** frequency estimator (§5.1); sampling accuracy and 100% hot-key detection (§8.2, Table 7).

#### Sheema Mateen Ba Abbad: split-allocation policy
- **Code:** `policy.py`. `allocate_splits` is the heap-based greedy allocation with a per-key cap, a shared replication budget and deterministic tie-breaking. `fixed_splits` is the fixed-factor control. Both validate their inputs.
- **Tests:** `test_policy.py`. These cover greedy order, budget exhaustion, deterministic ties and budget prefixes, empty inputs, and invalid targets, frequencies, limits, budgets and keys.
- **Evidence:** split allocations saved for every salted trial (`results/final_2026-11-30_*/allocations/`); policy sweeps in `final_2026-11-30_parameters/`; the policy evaluated over 6,480 logical allocation cases (`final_2026-11-30_sampling/policy_records.*`).
- **Report:** budget-constrained allocation and its driver cost (§5.2, Algorithm 1); policy sensitivity and the splitting ablation (§8.3, Table 8).

#### Brindha Senthilkumar: Spark joins and correctness
- **Code:** `joins.py`. `validate_dimension` checks for a unique, non-null `LongType` key. `ordinary_join` is the baseline. `salted_join` covers the `xxhash64` salt, the per-salt customer copies, the MERGE hint and the fallback to the ordinary join when nothing is split.
- **Tests:** `test_joins.py`. These cover duplicate rows and inner-join semantics, unsplit and empty inputs, invalid keys and schemas, and invalid split specifications.
- **Evidence:** 120 full-dataset exact multiset checks, all passing, in `correctness.json` of the main (54), parameters (50) and four resource phases (4 each).
- **Report:** the exact salted join and why its output equals the ordinary join (§5.3); code walkthrough (§6.3).

#### Sai Sony Malapati: workloads and benchmarking
- **Code:** `data.py` (seeded uniform, single-hot-key and finite-Zipf generator), `tuning.py` (six AQE profiles, geometric-mean selection), `final_study.py` (study driver with warmups, randomized method order and pairing) and `benchmark.py`.
- **Tests:** `test_data.py`, `test_tuning.py`, `test_final_study.py`, `test_benchmark_reporting.py`. These cover seed and partition independence, the exact hot-key count, the Zipf distribution, no held-out leakage into tuning, and pairing that never crosses cases.
- **Evidence:** `results/final_2026-11-30_main/` (validation tuning, `selection.json`, 405 primary trials).
- **Report:** data generation (§6.1); baselines and tuning (§7, Table 4); primary comparison (§8.1, Table 6, Figure 2).

#### Deep Uthale: metrics, plan verification and reproducibility
- **Code:** `metrics.py` (event-log shuffle, spill and task metrics), `heap_monitor.py` (50 ms `MemoryMXBean` sampling), `plans.py` (plan capture, sort-merge guard, broadcast detection) and `scripts/` (suite runner, summarizer, independent auditors).
- **Tests:** `test_metrics.py`, `test_heap_monitor.py`, `test_plans.py`, `test_plan_integration.py`.
- **Evidence:** `results/final_2026-11-30_resource_*` (four thread and heap settings), `results/final_*_independent_audit.json` (eight phases), `final_2026-11-30_summary/`, `docs/evidence_manifest.json`.
- **Report:** guards, monitors and evidence (§6.4); tests and audits (§6.5); reproduction map (Table 5); resource and memory study (Table 9).

Modules are listed by workstream. Code was reviewed and integrated jointly, so these lists do not record line-by-line authorship. All members contributed to the literature review, code review, experiment design, interpretation, the final report and the presentation.

---

## Scope and unfinished work

- **Completed:** single-machine local Spark study (1, 2 and 4 threads; 1 and 2 GiB heap), inner primary/foreign-key joins with unique, non-null customer keys.
- **Not completed (stretch goals):** multi-node cluster runs and network-capacity experiments. Local threads are not cluster nodes, so no distributed speedup is claimed.
- **Not supported:** many-to-many and outer joins.
- The selected AQE profile did not trigger skew splitting in the primary runs (it did in 48 validation trials). Even at 3M orders the whole shuffle was only about 137–144 MB, below the profile's 256 MiB skew threshold, so the comparison is with tuned AQE, which mainly coalesces partitions.
- AQE and the fixed factor were tuned once at 1M rows, 2 threads and 2 GiB, then reused unchanged. The validation-selected fixed factor was **1** (profile only, no splitting).
- Sampling and salting are established techniques. The contribution is the per-key allocation policy, its exact Spark integration and a controlled, reproducible evaluation.

## License

No license has been selected; all rights are reserved by the authors.
