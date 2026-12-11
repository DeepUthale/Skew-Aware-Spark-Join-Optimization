# Independent pilot log and plan audit

## Scope and conclusion

The completed pilot in `pilot_2026-10-27_verified` passed an independent audit of its saved Spark event log, trial records, timing summaries, and executed plans.

This was a read-only inspection of existing results. No Spark process was launched, no benchmark was rerun, and no new performance measurements were collected. This document records the audit; it does not represent an additional benchmark or an additional correctness run.

## Evidence inspected

- `event_logs/local-1793149341171`
- `event_metrics.json`
- `runs.json`
- `summary.json`
- All 60 files in `plans/`
- `config.json` and the recorded checks in `correctness.json` for context

The configured pilot uses 300,000 orders, 5,000 customer keys, two local cores, eight shuffle partitions, three distributions, five methods, and three measured repetitions per distribution and method.

## Verified counts

| Item | Verified result |
|---|---:|
| Timed job groups | 60 |
| Measured trials | 45 |
| Warmup trials | 15 |
| Tasks with matching start and successful end events | 1,467 |
| Successful tasks attributed to timed groups | 956 |
| Task events belonging to explicitly ungrouped jobs | 511 |
| Orphan task events without a known stage owner | 0 |
| Jobs with matching start and completion events | 376 |
| Submitted stage attempts with matching completion events | 412 |
| Application-end events | 1 |
| Task, job, or stage failures | 0 |
| Killed, unknown, or duplicate task attempts reported for timed groups | 0 |
| Missing task durations or resource metrics | 0 |
| Timing-summary rows independently recomputed | 15 |

The warning about 511 ungrouped task-end events is consistent with intentionally excluding work such as input generation, audits, and validation. Every one of those events belongs to a stage explicitly associated with an ungrouped job. None is an orphan event or evidence of a missing lifecycle record.

## Verification method

The audit read the raw JSON-line event log directly using Python's standard library rather than relying solely on the parser's saved output.

1. Matched task IDs, job IDs, and stage-attempt identities across their start and completion events. Checked completion reasons and confirmed normal application termination.
2. Reconstructed stage ownership from the first `SparkListenerJobStart` referencing each stage, including jobs without `spark.jobGroup.id`. Used that ownership to separate timed groups from ungrouped work.
3. Independently summed executor runtime, local plus remote shuffle-read bytes, shuffle-write bytes, memory spill, and disk spill for every timed group. Independently computed the maximum task peak-execution-memory value.
4. Reconstructed task durations from finish time minus launch time. Recomputed the median, interpolated 95th percentile, maximum, and maximum-to-median ratio. All matched the saved metrics, allowing ordinary floating-point tolerance for interpolated values.
5. Compared task counts at group, stage, and stage-attempt levels. Confirmed that each resource metric's availability count and the duration sample count equal the group's successful-task count. Checked job IDs and SQL execution IDs against the log.
6. Confirmed that all 60 `runs.json` entries contain the corresponding `event_metrics.json` summary and that their output-row counts are 300,000.
7. Recomputed the median, minimum, maximum, and sample standard deviation of measured runtime for all 15 distribution-method combinations. Each summary uses three measured repetitions and excludes warmups.
8. Inspected every saved executed plan. Compared its main join operator with the latest matching SQL plan in the event log and checked the final-state marker for adaptive plans.

All checks passed. This audit did not rerun the exact multiset checks recorded in `correctness.json`.

## Executed plan findings

| Plan finding | All trials including warmups | Measured trials |
|---|---:|---:|
| Main join is sort-merge | 48 | 36 |
| Main join is broadcast hash | 12 | 9 |
| Adaptive plan with `isFinalPlan=true` | 48 | 36 |
| Ordinary nonadaptive plan | 12 | 9 |

All 60 saved main-join operators agree with the latest corresponding event-log plans. The default-planner reference uses broadcast hash joins; the four controlled methods use sort-merge joins.

Sixteen salted plans also contain a broadcast of the small split lookup. Their main orders-to-customers joins remain sort-merge joins. No executed plan contains an AQE skew-split marker.

## Interpretation and limits

- The grouped trials recorded zero memory spill, zero disk spill, and zero remote shuffle-read bytes. This run does not establish behavior under memory pressure or distributed network costs.
- AQE skew splitting did not activate. The results characterize the selected join strategies and preparation overhead at this local pilot scale; they do not establish a benefit over actively splitting AQE skew joins.
- Group-wide task-duration statistics combine profiling, shuffle, join, and final aggregation work. Use the per-stage records when interpreting join-task imbalance.
- `owned_stage_count` includes stages declared as dependencies, including references that execute no tasks. It is not the count of executed stages.
- Spark task peak execution memory is not JVM heap usage or a simultaneous cluster-memory peak.
- Three measured repetitions provide descriptive results. JVM warmup, operating-system caching, and the small local configuration limit generalization.
- The fixed salt factor is predeclared, not tuned. Fair tuning and broader workload or resource studies remain follow-up work.

The audit supports the integrity of the saved pilot records, their attribution, the reported summary calculations, and the documented plan choices.
