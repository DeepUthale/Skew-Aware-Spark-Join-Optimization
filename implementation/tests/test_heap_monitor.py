"""Meaningful heap-observation contract tests, with no Spark process required."""
import threading
import time
from types import SimpleNamespace

import pytest

from skewjoin.heap_monitor import HeapMonitor


def reading(used=100, committed=1000, maximum=2000):
    return {"used_bytes": used, "committed_bytes": committed, "max_bytes": maximum}


def test_endpoint_peak_reset_and_stable_result():
    values = iter([reading(100), reading(300), reading(50), reading(75)])
    monitor = HeapMonitor(lambda: next(values), interval_seconds=10)
    monitor.start()
    result = monitor.stop()
    assert result["sample_count"] == 2
    assert result["initial_used_bytes"] == 100
    assert result["final_used_bytes"] == result["sampled_peak_used_bytes"] == 300
    assert result["max_heap_bytes"] == 2000
    assert result["status"] == "complete"
    result["samples"].clear()
    assert monitor.stop()["sample_count"] == len(monitor.stop()["samples"]) == 2
    monitor.start()
    reset = monitor.stop()
    assert reset["sample_count"] == 2
    assert reset["sampled_peak_used_bytes"] == 75
    assert reset["scope"] == "whole_local_spark_jvm_heap"
    assert "may miss peaks" in reset["interpretation"]


def test_poll_observes_interior_peak_without_calling_gc():
    read_in_background = threading.Event()
    calls = 0

    def supplier():
        nonlocal calls
        calls += 1
        if threading.current_thread().name == "local-jvm-heap-sampler":
            read_in_background.set()
            return reading(800)
        return reading(100)

    monitor = HeapMonitor(supplier, interval_seconds=0.005)
    monitor.start()
    assert read_in_background.wait(1)
    result = monitor.stop()
    assert result["sample_count"] >= 3
    assert result["sampled_peak_used_bytes"] == 800
    assert result["final_used_bytes"] == 100
    assert result["sample_count"] == calls


def test_failed_read_is_explicit_and_does_not_become_zero():
    def broken():
        raise RuntimeError("unavailable JVM")

    monitor = HeapMonitor(broken, interval_seconds=10).start()
    result = monitor.stop()
    assert result["status"] == "partial"
    assert result["error_count"] == 2
    assert result["sample_count"] == 0
    assert result["sampled_peak_used_bytes"] is None
    assert "RuntimeError: unavailable JVM" in result["errors"][0]["error"]


def test_shutdown_timeout_is_partial_and_cannot_restart_live_reader():
    entered = threading.Event()
    release = threading.Event()

    def supplier():
        if threading.current_thread().name == "local-jvm-heap-sampler":
            entered.set()
            release.wait(2)
        return reading()

    monitor = HeapMonitor(supplier, interval_seconds=0.005, stop_timeout_seconds=0.01).start()
    try:
        assert entered.wait(1)
        start = time.perf_counter()
        result = monitor.stop()
        assert time.perf_counter() - start < 0.5
        assert result["reader_stop_timed_out"]
        assert result["status"] == "partial"
        assert result["sample_count"] == 1
        with pytest.raises(RuntimeError, match="previous reader"):
            monitor.start()
    finally:
        release.set()
        monitor._thread.join(1)
    assert monitor.stop() == result


@pytest.mark.parametrize("kwargs", [{"interval_seconds": 0}, {"interval_seconds": float("nan")},
                                    {"interval_seconds": True}, {"stop_timeout_seconds": -1}])
def test_invalid_settings_fail(kwargs):
    with pytest.raises(ValueError):
        HeapMonitor(reading, **kwargs)


@pytest.mark.parametrize("values", [reading(-1), reading(1001), reading(maximum=500),
                                    {**reading(), "used_bytes": 1.5}, reading(maximum=-2)])
def test_invalid_memory_snapshots_fail_explicitly(values):
    result = HeapMonitor(lambda: values, interval_seconds=10).start().stop()
    assert result["sample_count"] == 0
    assert result["error_count"] == 2
    assert result["status"] == "partial"


def test_undefined_maximum_is_null_and_not_negative_memory():
    result = HeapMonitor(lambda: reading(maximum=-1), interval_seconds=10).start().stop()
    assert result["max_heap_bytes"] is None
    assert result["sampled_peak_used_bytes"] == 100


def test_stop_without_start_and_double_start_fail():
    monitor = HeapMonitor(reading)
    with pytest.raises(RuntimeError, match="not been started"):
        monitor.stop()
    monitor.start()
    try:
        with pytest.raises(RuntimeError, match="already running"):
            monitor.start()
    finally:
        monitor.stop()


@pytest.mark.parametrize("master", ["spark://host:7077", "yarn", "local-cluster[2,1,1024]"])
def test_remote_mode_rejected_before_gateway_access(master):
    spark = SimpleNamespace(sparkContext=SimpleNamespace(master=master))
    with pytest.raises(ValueError, match="local/local"):
        HeapMonitor.from_spark(spark)


@pytest.mark.parametrize("master", ["local", "local[2]", "local[*]", "local[2, 4]"])
def test_java_memorybean_adapter(master):
    usage = SimpleNamespace(getUsed=lambda: 100, getCommitted=lambda: 200, getMax=lambda: 300)
    factory = SimpleNamespace(getMemoryMXBean=lambda: SimpleNamespace(getHeapMemoryUsage=lambda: usage))
    jvm = SimpleNamespace(java=SimpleNamespace(lang=SimpleNamespace(management=SimpleNamespace(ManagementFactory=factory))))
    spark = SimpleNamespace(sparkContext=SimpleNamespace(master=master, _jvm=jvm))
    result = HeapMonitor.from_spark(spark, interval_seconds=10).start().stop()
    assert result["sampled_peak_used_bytes"] == 100
    assert result["sampled_peak_committed_bytes"] == 200
    assert result["max_heap_bytes"] == 300
