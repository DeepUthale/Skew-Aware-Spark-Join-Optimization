"""Synthetic Spark event-log tests; no Spark installation is required."""

import json
import tempfile
import unittest
from pathlib import Path
from skewjoin.metrics import parse_event_logs


def job(job_id=0, stages=(0,), group="trial", sql="7"):
    properties = {"spark.sql.execution.id": sql}
    if group is not None:
        properties["spark.jobGroup.id"] = group
    return {"Event": "SparkListenerJobStart", "Job ID": job_id, "Stage IDs": list(stages), "Properties": properties}


def task(index=0, duration=100, stage=0, stage_attempt=0, attempt=0, reason="Success", task_id=None):
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": stage,
        "Stage Attempt ID": stage_attempt,
        "Task End Reason": {"Reason": reason},
        "Task Info": {"Task ID": index if task_id is None else task_id, "Index": index, "Attempt": attempt, "Launch Time": 1000, "Finish Time": 1000 + duration},
        "Task Metrics": {
            "Executor Run Time": duration - 10,
            "Shuffle Read Metrics": {"Local Bytes Read": 20, "Remote Bytes Read": 30},
            "Shuffle Write Metrics": {"Shuffle Bytes Written": 70},
            "Memory Bytes Spilled": 4,
            "Disk Bytes Spilled": 2,
            "Peak Execution Memory": duration * 10,
        },
    }


class EventLogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.directory = Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)

    def write(self, events, name="local-test"):
        path = self.directory / name
        path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
        return path

    def parse(self):
        return parse_event_logs(self.directory)

    def test_successful_metrics_and_interpolated_percentiles(self):
        self.write([job(), task(0, 100), task(1, 300)])
        result = self.parse()["trial"]
        self.assertEqual(result["successful_task_count"], 2)
        self.assertEqual(result["task_duration_ms_p50"], 200)
        self.assertEqual(result["task_duration_ms_p95"], 290)
        self.assertEqual(result["task_duration_ms_max"], 300)
        self.assertEqual(result["task_duration_max_to_median"], 1.5)
        self.assertEqual(result["executor_run_time_ms"], 380)
        self.assertEqual(result["shuffle_read_bytes"], 100)
        self.assertEqual(result["shuffle_write_bytes"], 140)
        self.assertEqual(result["memory_bytes_spilled"], 8)
        self.assertEqual(result["disk_bytes_spilled"], 4)
        self.assertEqual(result["peak_execution_memory_bytes"], 3000)
        self.assertNotIn("heap_usage_bytes", result)
        self.assertEqual(result["sql_execution_ids"], ["7"])
        self.assertEqual(result["stages"][0]["successful_task_count"], 2)

    def test_failed_and_killed_attempts_do_not_pollute_metrics(self):
        self.write([job(), task(0, 900, reason="ExceptionFailure"), task(1, 800, reason="TaskKilled"), task(0, 100, attempt=1, task_id=10)])
        result = self.parse()["trial"]
        self.assertEqual(result["successful_task_count"], 1)
        self.assertEqual(result["failed_task_attempt_count"], 1)
        self.assertEqual(result["killed_task_attempt_count"], 1)
        self.assertEqual(result["executor_run_time_ms"], 90)
        self.assertEqual(result["task_duration_ms_max"], 100)

    def test_duplicate_events_and_speculative_successes_are_counted_once(self):
        success = task()
        self.write([job(), success, success, task(attempt=1, task_id=99, duration=200)])
        result = self.parse()["trial"]
        self.assertEqual(result["successful_task_count"], 1)
        self.assertEqual(result["duplicate_task_end_event_count"], 1)
        self.assertEqual(result["duplicate_successful_attempt_count"], 1)
        self.assertEqual(result["executor_run_time_ms"], 90)

    def test_shared_stage_not_charged_again_to_later_group(self):
        self.write([job(group="profile"), task(), job(1, (0, 1), "join"), task(0, 200, stage=1)])
        results = self.parse()
        self.assertEqual(results["profile"]["successful_task_count"], 1)
        self.assertEqual(results["join"]["successful_task_count"], 1)
        self.assertEqual(results["join"]["task_duration_ms_max"], 200)
        self.assertEqual(results["join"]["shared_stage_reference_count"], 1)
        shared = results["join"]["stages"][0]
        self.assertFalse(shared["owned"])
        self.assertEqual(shared["owner_job_group"], "profile")
        self.assertIsNone(shared["executor_run_time_ms"])

    def test_multiple_jobs_in_one_group_do_not_duplicate_shared_stage(self):
        self.write([job(), task(), job(1, (0, 1)), task(0, 200, stage=1)])
        result = self.parse()["trial"]
        self.assertEqual(result["job_ids"], [0, 1])
        self.assertEqual(result["successful_task_count"], 2)
        self.assertEqual(result["owned_stage_count"], 2)
        self.assertEqual(result["stages"][0]["referenced_job_ids"], [0, 1])

    def test_stage_retry_preserves_successful_work_from_both_attempts(self):
        self.write([job(), task(), {"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": 0, "Stage Attempt ID": 0, "Failure Reason": "Fetch failed"}}, task(stage_attempt=1, duration=200), {"Event": "SparkListenerJobEnd", "Job ID": 0, "Job Result": {"Result": "JobFailed"}}])
        result = self.parse()["trial"]
        self.assertEqual(result["successful_task_count"], 2)
        self.assertEqual(result["failed_stage_attempt_count"], 1)
        self.assertEqual(result["failed_job_count"], 1)
        self.assertEqual(len(result["stages"][0]["attempts"]), 2)

    def test_no_tasks_and_missing_metric_fields_are_not_invented_zeros(self):
        incomplete = task()
        incomplete.pop("Task Metrics")
        incomplete["Task Info"].pop("Finish Time")
        self.write([job(group="empty"), job(1, (1,), "partial"), {**incomplete, "Stage ID": 1}])
        results = self.parse()
        for group in ("empty", "partial"):
            self.assertIsNone(results[group]["executor_run_time_ms"])
            self.assertIsNone(results[group]["task_duration_ms_p50"])
        self.assertEqual(results["empty"]["successful_task_count"], 0)
        self.assertEqual(results["partial"]["missing_task_metrics_count"], 1)
        self.assertEqual(results["partial"]["missing_task_duration_count"], 1)

    def test_ungrouped_stage_is_not_reassigned_and_unknown_events_are_safe(self):
        self.write([job(group=None), task(), job(1, (0,), "later"), task(stage=99), {"Event": "FutureSparkEvent"}])
        with self.assertWarnsRegex(RuntimeWarning, "without a grouped stage owner"):
            result = self.parse()["later"]
        self.assertEqual(result["successful_task_count"], 0)
        self.assertEqual(result["shared_stage_reference_count"], 1)
        self.assertEqual(result["log_unattributed_task_end_count"], 2)

    def test_missing_application_and_job_end_events_are_supported(self):
        self.write([job(), task()])
        result = self.parse()["trial"]
        self.assertTrue(result["application_ids"][0].startswith("file:"))
        self.assertEqual(result["failed_job_count"], 0)

    def test_applications_isolate_repeated_stage_and_task_ids(self):
        for suffix in ("a", "b"):
            self.write([{"Event": "SparkListenerApplicationStart", "App ID": suffix}, job(), task()], name=suffix)
        result = self.parse()["trial"]
        self.assertEqual(result["successful_task_count"], 2)
        self.assertEqual(result["application_ids"], ["a", "b"])

    def test_crc_hidden_files_and_unrelated_directories_are_ignored(self):
        self.write([job(), task()])
        (self.directory / ".local-test.crc").write_bytes(b"not json")
        (self.directory / "other.crc").write_bytes(b"not json")
        (self.directory / "unrelated").mkdir()
        (self.directory / "_SUCCESS").touch()
        self.assertEqual(self.parse()["trial"]["successful_task_count"], 1)

    def test_compressed_files_and_rolling_logs_fail_explicitly(self):
        compressed = self.directory / "local-test.lz4.inprogress"
        compressed.write_bytes(b"compressed")
        with self.assertRaisesRegex(ValueError, "compress=false"):
            self.parse()
        compressed.unlink()
        (self.directory / "eventlog_v2_local-test").mkdir()
        with self.assertRaisesRegex(ValueError, "rolling.enabled=false"):
            self.parse()

    def test_binary_log_without_compression_suffix_fails_explicitly(self):
        (self.directory / "local-test").write_bytes(b"\x1f\x8b\xff")
        with self.assertRaisesRegex(ValueError, "compress=false"):
            self.parse()

    def test_ascii_compatible_compression_magic_is_not_skipped_as_partial_json(self):
        (self.directory / "local-test").write_bytes(b"\x04\x22\x4d\x18payload")
        with self.assertRaisesRegex(ValueError, "compress=false"):
            self.parse()

    def test_invalid_utf8_log_fails_explicitly(self):
        (self.directory / "local-test").write_bytes(b"\xffinvalid")
        with self.assertRaisesRegex(ValueError, "uncompressed UTF-8"):
            self.parse()

    def test_partial_final_event_warns_but_malformed_complete_event_fails(self):
        path = self.write([job(), task()])
        with path.open("a") as stream:
            stream.write('{"Event":')
        with self.assertWarnsRegex(RuntimeWarning, "partial final event"):
            self.assertEqual(self.parse()["trial"]["successful_task_count"], 1)
        path.write_text('not json\n')
        with self.assertRaisesRegex(ValueError, "Invalid Spark JSON event"):
            self.parse()

    def test_zero_duration_has_no_division_by_zero(self):
        event = task(duration=0)
        event["Task Metrics"]["Executor Run Time"] = 0
        self.write([job(), event])
        result = self.parse()["trial"]
        self.assertEqual(result["task_duration_ms_p50"], 0)
        self.assertIsNone(result["task_duration_max_to_median"])
        self.assertEqual(result["executor_run_time_ms"], 0)

    def test_empty_directory_has_no_fake_groups(self):
        self.assertEqual(self.parse(), {})


if __name__ == "__main__":
    unittest.main()
