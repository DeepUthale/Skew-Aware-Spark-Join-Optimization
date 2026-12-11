"""Read uncompressed Spark 3.5 JSON-line event logs using only the standard library."""

from __future__ import annotations

import json
import math
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


_SUM_METRICS = (
    "executor_run_time_ms",
    "shuffle_read_bytes",
    "shuffle_write_bytes",
    "memory_bytes_spilled",
    "disk_bytes_spilled",
)
_COUNTERS = (
    "successful_task_count",
    "failed_task_attempt_count",
    "killed_task_attempt_count",
    "unknown_task_end_count",
    "duplicate_successful_attempt_count",
    "duplicate_task_end_event_count",
    "missing_task_metrics_count",
    "missing_task_duration_count",
)
_COMPRESSED_SUFFIXES = {".gz", ".gzip", ".lz4", ".lzf", ".snappy", ".zstd", ".zst", ".bz2", ".xz", ".zip"}
_COMPRESSED_MAGIC = (b"\x04\x22\x4d\x18", b"\x1f\x8b", b"\x28\xb5\x2f\xfd", b"BZh", b"\xfd7zXZ\x00", b"PK\x03\x04", b"\xff\x06\x00\x00sNaPpY", b"ZV")


def _number(value: Any) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if math.isfinite(value) and value >= 0 else None


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    low, high = math.floor(position), math.ceil(position)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


@dataclass
class _Accumulator:
    counts: dict[str, int] = field(default_factory=lambda: dict.fromkeys(_COUNTERS, 0))
    values: dict[str, list[int | float]] = field(default_factory=lambda: {k: [] for k in (*_SUM_METRICS, "peak_execution_memory_bytes")})
    durations: list[float] = field(default_factory=list)
    event_ids: set[tuple[Any, ...]] = field(default_factory=set)
    successful_slots: set[tuple[str, Any]] = field(default_factory=set)
    task_end_event_count: int = 0

    def ingest(self, event: dict[str, Any]) -> None:
        self.task_end_event_count += 1
        info = event.get("Task Info") or {}
        reason = event.get("Task End Reason") or {}
        reason_name = reason.get("Reason") if isinstance(reason, dict) else reason
        identity = (info.get("Task ID"), info.get("Index"), info.get("Attempt"), info.get("Launch Time"), info.get("Finish Time"), reason_name)
        # Some truncated logs have no task identity at all; do not collapse those.
        identifiable = any(info.get(k) is not None for k in ("Task ID", "Index", "Launch Time"))
        if identifiable and identity in self.event_ids:
            self.counts["duplicate_task_end_event_count"] += 1
            return
        if identifiable:
            self.event_ids.add(identity)
        if reason_name == "TaskKilled" or info.get("Killed"):
            self.counts["killed_task_attempt_count"] += 1
            return
        if reason_name != "Success" or info.get("Failed"):
            key = "failed_task_attempt_count" if reason_name or info.get("Failed") else "unknown_task_end_count"
            self.counts[key] += 1
            return
        slot = None
        if info.get("Index") is not None:
            slot = ("index", info["Index"])
        elif info.get("Task ID") is not None:
            slot = ("task_id", info["Task ID"])
        if slot is not None and slot in self.successful_slots:
            self.counts["duplicate_successful_attempt_count"] += 1
            return
        if slot is not None:
            self.successful_slots.add(slot)
        self.counts["successful_task_count"] += 1
        launch, finish = _number(info.get("Launch Time")), _number(info.get("Finish Time"))
        if launch is not None and finish is not None and finish >= launch:
            self.durations.append(float(finish - launch))
        else:
            self.counts["missing_task_duration_count"] += 1
        metrics = event.get("Task Metrics")
        if not isinstance(metrics, dict):
            self.counts["missing_task_metrics_count"] += 1
            return
        for output, spark_key in (
            ("executor_run_time_ms", "Executor Run Time"),
            ("memory_bytes_spilled", "Memory Bytes Spilled"),
            ("disk_bytes_spilled", "Disk Bytes Spilled"),
            ("peak_execution_memory_bytes", "Peak Execution Memory"),
        ):
            value = _number(metrics.get(spark_key))
            if value is not None:
                self.values[output].append(value)
        read = metrics.get("Shuffle Read Metrics") or {}
        local, remote = _number(read.get("Local Bytes Read")), _number(read.get("Remote Bytes Read"))
        if local is not None or remote is not None:
            self.values["shuffle_read_bytes"].append((local or 0) + (remote or 0))
        write = metrics.get("Shuffle Write Metrics") or {}
        value = _number(write.get("Shuffle Bytes Written"))
        if value is not None:
            self.values["shuffle_write_bytes"].append(value)

    def merge(self, other: _Accumulator) -> None:
        for key in self.counts:
            self.counts[key] += other.counts[key]
        for key in self.values:
            self.values[key].extend(other.values[key])
        self.durations.extend(other.durations)
        self.task_end_event_count += other.task_end_event_count

    def summary(self) -> dict[str, Any]:
        median = _percentile(self.durations, 0.5)
        maximum = max(self.durations) if self.durations else None
        result: dict[str, Any] = dict(self.counts)
        result.update({
            "task_duration_ms_p50": median,
            "task_duration_ms_p95": _percentile(self.durations, 0.95),
            "task_duration_ms_max": maximum,
            "task_duration_max_to_median": maximum / median if median else None,
            "task_duration_sample_count": len(self.durations),
            "reported_metric_task_counts": {k: len(v) for k, v in self.values.items()},
        })
        result.update({k: sum(self.values[k]) if self.values[k] else None for k in _SUM_METRICS})
        peak = self.values["peak_execution_memory_bytes"]
        result["peak_execution_memory_bytes"] = max(peak) if peak else None
        return result


@dataclass
class _Stage:
    owner_known: bool = False
    owner: str | None = None
    attempts: dict[int, _Accumulator] = field(default_factory=dict)
    failed_attempts: set[int] = field(default_factory=set)
    references: dict[str, set[int]] = field(default_factory=dict)


def _log_files(directory: Path) -> list[Path]:
    if not directory.is_dir():
        raise NotADirectoryError(f"Spark event-log directory does not exist: {directory}")
    files = []
    for path in sorted(directory.iterdir()):
        if path.name.startswith(".") or path.name.endswith(".crc") or path.name == "_SUCCESS":
            continue
        if path.is_dir():
            if path.name.startswith("eventlog_v2_"):
                raise ValueError("Rolling Spark event logs are not supported; set spark.eventLog.rolling.enabled=false.")
            continue
        if not path.is_file():
            continue
        if any(suffix.lower() in _COMPRESSED_SUFFIXES for suffix in path.suffixes):
            raise ValueError(f"Compressed Spark event logs are not supported: {path}. Set spark.eventLog.compress=false.")
        with path.open("rb") as stream:
            prefix = stream.read(12)
        if prefix.startswith(_COMPRESSED_MAGIC):
            raise ValueError(f"Compressed Spark event logs are not supported: {path}. Set spark.eventLog.compress=false.")
        files.append(path)
    return files


def parse_event_logs(log_dir: str | Path) -> dict[str, dict[str, Any]]:
    """Return ``{spark.jobGroup.id: summary}`` for nonrolling Spark 3.5 logs.

    Read uncompressed UTF-8 JSON-line files directly inside ``log_dir``. Ignore
    CRC/hidden files and unrelated subdirectories; explicitly reject recognized
    compressed files and rolling-event-log directories. Missing lifecycle
    events are tolerated. A partial final JSON line is skipped with a warning;
    other malformed lines raise ValueError with their file and line number.

    A stage belongs to its first JobStart, even if that job has no group. A
    later job referencing that stage gets a shared-stage reference and no copy
    of the stage's task metrics. Application IDs isolate reused stage/job IDs;
    without ApplicationStart, the source file identifies the application.
    This is an attribution convention, not a division of shared-stage cost.

    Only successful TaskEnd events contribute resource/timing metrics. Within
    each stage attempt, retain the first successful task per task index (Task
    ID is the fallback), excluding duplicate/speculative successes. Different
    stage attempts remain separate, so successful work before a stage retry
    is included. Failed/killed attempts are counted but their resource metrics
    are excluded. These metrics do not measure total work spent on failures.

    Summary keys:
      job_ids, application_ids, sql_execution_ids: sorted identifying lists.
      successful_task_count, failed_task_attempt_count,
      killed_task_attempt_count, unknown_task_end_count,
      duplicate_successful_attempt_count, duplicate_task_end_event_count,
      missing_task_metrics_count, missing_task_duration_count: integer counts.
      task_duration_ms_p50/p95/max: Task Info finish minus launch, milliseconds;
        percentiles use linear interpolation at (n - 1) * percentile.
      task_duration_max_to_median: maximum / p50, or None if p50 is zero.
      task_duration_sample_count: number of valid durations.
      executor_run_time_ms: summed Executor Run Time, not CPU time.
      shuffle_read_bytes: summed local plus remote shuffle bytes.
      shuffle_write_bytes, memory_bytes_spilled, disk_bytes_spilled: sums.
      peak_execution_memory_bytes: maximum Spark task Peak Execution Memory;
        this is NOT JVM heap usage or a simultaneous cluster memory peak.
      reported_metric_task_counts: availability count for each resource metric.
      failed_job_count, failed_stage_attempt_count: reported failure counts.
      owned_stage_count, shared_stage_reference_count: stage ownership counts.
      stages: application_id, stage_id, owned, owner_job_group,
        referenced_job_ids, failed_stage_attempt_count, task counts/metrics,
        and per-attempt dictionaries in attempts.
      log_unattributed_task_end_count: global events without a grouped owner,
        repeated in each summary for diagnosis (often validation work).
      warnings: diagnostic strings, also emitted as RuntimeWarning.

    Groups without successful tasks still appear with zero counts and None
    timing/resource metrics. Missing metric fields contribute no observation,
    not an invented zero; availability counts reveal partial summaries.
    Unattributed events never create a synthetic group. Exact percentiles keep
    per-task observations in memory although input files are read line by line.
    """
    stages: dict[tuple[str, int], _Stage] = {}
    groups: dict[str, dict[str, set[Any]]] = {}
    jobs: dict[tuple[str, int], str | None] = {}
    failed_jobs: set[tuple[str, int]] = set()
    diagnostics: list[str] = []

    for path in _log_files(Path(log_dir)):
        application = "file:" + str(path.resolve())
        try:
            with path.open("r", encoding="utf-8") as stream:
                for line_number, line in enumerate(stream, 1):
                    if not line.strip():
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError as exc:
                        if not line.endswith("\n") and line.lstrip().startswith("{"):
                            diagnostics.append(f"Skipped partial final event at {path.name}:{line_number}.")
                            continue
                        raise ValueError(f"Invalid Spark JSON event at {path}:{line_number}: {exc.msg}") from exc
                    if not isinstance(event, dict):
                        raise ValueError(f"Spark event must be an object at {path}:{line_number}.")
                    kind = event.get("Event", "")
                    if kind == "SparkListenerApplicationStart":
                        application = str(event.get("App ID") or application)
                    elif kind == "SparkListenerJobStart":
                        job_id = int(event["Job ID"])
                        properties = event.get("Properties") or {}
                        raw_group = properties.get("spark.jobGroup.id")
                        group = str(raw_group) if raw_group is not None else None
                        jobs[(application, job_id)] = group
                        stage_ids = event.get("Stage IDs")
                        if stage_ids is None:
                            stage_ids = [s["Stage ID"] for s in event.get("Stage Infos", [])]
                        if group is not None:
                            g = groups.setdefault(group, {"job_ids": set(), "application_ids": set(), "sql_execution_ids": set()})
                            g["job_ids"].add(job_id)
                            g["application_ids"].add(application)
                            sql_id = properties.get("spark.sql.execution.id")
                            if sql_id is not None:
                                g["sql_execution_ids"].add(str(sql_id))
                        for stage_id in stage_ids:
                            stage = stages.setdefault((application, int(stage_id)), _Stage())
                            if not stage.owner_known:
                                stage.owner_known, stage.owner = True, group
                            if group is not None:
                                stage.references.setdefault(group, set()).add(job_id)
                    elif kind == "SparkListenerTaskEnd":
                        stage_id = event.get("Stage ID")
                        if stage_id is None:
                            # A sentinel stays unowned and cannot collide with a valid stage.
                            stage_id = -1
                        stage = stages.setdefault((application, int(stage_id)), _Stage())
                        attempt = int(event.get("Stage Attempt ID", 0))
                        stage.attempts.setdefault(attempt, _Accumulator()).ingest(event)
                    elif kind == "SparkListenerStageCompleted":
                        info = event.get("Stage Info") or {}
                        if info.get("Stage ID") is not None and info.get("Failure Reason"):
                            stage = stages.setdefault((application, int(info["Stage ID"])), _Stage())
                            stage.failed_attempts.add(int(info.get("Stage Attempt ID", 0)))
                    elif kind == "SparkListenerJobEnd":
                        result = event.get("Job Result") or {}
                        if isinstance(result, dict) and result.get("Result") == "JobFailed":
                            failed_jobs.add((application, int(event["Job ID"])))
        except UnicodeDecodeError as exc:
            raise ValueError(f"Spark event log is not uncompressed UTF-8 JSON: {path}. Set spark.eventLog.compress=false.") from exc

    unattributed = sum(acc.task_end_event_count for stage in stages.values() if stage.owner is None for acc in stage.attempts.values())
    if unattributed:
        diagnostics.append(f"Ignored {unattributed} task-end events without a grouped stage owner; these may be ungrouped validation tasks or incomplete logs.")
    output: dict[str, dict[str, Any]] = {}
    for group, identifiers in sorted(groups.items()):
        combined = _Accumulator()
        stage_rows = []
        failed_stage_count = 0
        owned_count = 0
        for (application, stage_id), stage in sorted(stages.items()):
            if group not in stage.references:
                continue
            owned = stage.owner == group
            stage_acc = _Accumulator()
            attempt_rows = []
            if owned:
                owned_count += 1
                failed_stage_count += len(stage.failed_attempts)
                for attempt_id, accumulator in sorted(stage.attempts.items()):
                    stage_acc.merge(accumulator)
                    attempt_rows.append({"stage_attempt_id": attempt_id, **accumulator.summary()})
                combined.merge(stage_acc)
            stage_rows.append({
                "application_id": application,
                "stage_id": stage_id,
                "owned": owned,
                "owner_job_group": stage.owner,
                "referenced_job_ids": sorted(stage.references[group]),
                "failed_stage_attempt_count": len(stage.failed_attempts) if owned else 0,
                **stage_acc.summary(),
                "attempts": attempt_rows,
            })
        output[group] = {
            **{key: sorted(value) for key, value in identifiers.items()},
            **combined.summary(),
            "failed_job_count": sum(jobs.get(job) == group for job in failed_jobs),
            "failed_stage_attempt_count": failed_stage_count,
            "owned_stage_count": owned_count,
            "shared_stage_reference_count": len(stage_rows) - owned_count,
            "stages": stage_rows,
            "log_unattributed_task_end_count": unattributed,
            "warnings": list(diagnostics),
        }
    for diagnostic in diagnostics:
        warnings.warn(diagnostic, RuntimeWarning, stacklevel=2)
    return output
