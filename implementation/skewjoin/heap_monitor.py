"""Sample the whole JVM heap during a local-mode Spark trial.

This measures MemoryMXBean heap *used* bytes, not task execution memory,
process RSS, Python memory, or remote executor heaps. Sampling can miss peaks;
the result is a lower bound on the true peak within the observation window.
Java may retain objects between trials. We deliberately do not trigger GC.

Reference: https://docs.oracle.com/en/java/javase/17/docs/api/java.management/
java/lang/management/MemoryMXBean.html#getHeapMemoryUsage()
"""
from __future__ import annotations

import copy
import math
import re
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any


class HeapMonitor:
    """Reusable per-trial sampler with an injectable reader for non-Spark tests.

    ``read_heap`` returns integer ``used_bytes``, ``committed_bytes`` and
    ``max_bytes`` (the last may be -1 when Java reports an undefined maximum).
    Call ``start`` immediately before starting the trial timer, and ``stop``
    immediately after stopping it. Endpoint observations bracket the timer;
    their small additional observation window is reported explicitly.

    All compared methods must use the same instrumentation. Polling overhead
    is not subtracted from timings. A blocked background reader is abandoned
    after the bounded join timeout and causes a partial, not complete, result.
    """

    def __init__(self, read_heap: Callable[[], Mapping[str, int]], *,
                 interval_seconds: float = 0.05, stop_timeout_seconds: float = 2.0):
        for name, value in (("interval_seconds", interval_seconds),
                            ("stop_timeout_seconds", stop_timeout_seconds)):
            if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be a positive finite number")
        self._read_heap = read_heap
        self.interval_seconds = float(interval_seconds)
        self.stop_timeout_seconds = float(stop_timeout_seconds)
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._result: dict[str, Any] | None = None
        self._started = False
        self._recording = False

    @classmethod
    def from_spark(cls, spark, *, interval_seconds: float = 0.05,
                   stop_timeout_seconds: float = 2.0) -> HeapMonitor:
        """Bind a Java 17 MemoryMXBean without starting Spark or changing GC.

        Local execution shares the driver JVM. This API rejects cluster mode
        rather than mislabeling driver-only observations as executor memory.
        """
        master = spark.sparkContext.master
        if master != "local" and not re.fullmatch(r"local\[(?:\*|[1-9]\d*)(?:,\s*[1-9]\d*)?\]", master):
            raise ValueError("HeapMonitor supports local/local[n] only; remote executor heaps are not observed")
        bean = spark.sparkContext._jvm.java.lang.management.ManagementFactory.getMemoryMXBean()

        def read_heap():
            usage = bean.getHeapMemoryUsage()
            return {"used_bytes": int(usage.getUsed()),
                    "committed_bytes": int(usage.getCommitted()),
                    "max_bytes": int(usage.getMax())}

        return cls(read_heap, interval_seconds=interval_seconds,
                   stop_timeout_seconds=stop_timeout_seconds)

    def _sample(self) -> None:
        read_start = time.perf_counter()
        try:
            values = dict(self._read_heap())
            for key in ("used_bytes", "committed_bytes", "max_bytes"):
                if isinstance(values.get(key), bool) or not isinstance(values.get(key), int):
                    raise ValueError(f"Heap reader returned noninteger {key}")
            used, committed, maximum = (values[k] for k in ("used_bytes", "committed_bytes", "max_bytes"))
            if used < 0 or committed < used or maximum < -1 or (maximum != -1 and committed > maximum):
                raise ValueError("Heap reader returned inconsistent MemoryUsage values")
            end = time.perf_counter()
            sample = {"elapsed_seconds": end - self._start_time,
                      "read_seconds": end - read_start,
                      "used_bytes": used, "committed_bytes": committed,
                      "max_bytes": None if maximum == -1 else maximum}
            with self._lock:
                if self._recording:
                    self._samples.append(sample)
        except Exception as exc:
            with self._lock:
                if self._recording:
                    self._errors.append({"elapsed_seconds": time.perf_counter() - self._start_time,
                                         "error": f"{type(exc).__name__}: {exc}"})

    def _poll(self) -> None:
        while not self._stop.wait(self.interval_seconds):
            self._sample()

    def start(self) -> HeapMonitor:
        """Reset previous measurements and synchronously collect a baseline."""
        if self._recording or (self._thread is not None and self._thread.is_alive()):
            raise RuntimeError("Heap monitor is already running or its previous reader has not stopped")
        self._samples: list[dict[str, Any]] = []
        self._errors: list[dict[str, Any]] = []
        self._result = None
        self._start_time = time.perf_counter()
        self._stop = threading.Event()
        self._started = True
        self._recording = True
        self._sample()
        self._thread = threading.Thread(target=self._poll, name="local-jvm-heap-sampler", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> dict[str, Any]:
        """Return a stable, JSON-ready result; repeated calls are idempotent."""
        if not self._started:
            raise RuntimeError("Heap monitor has not been started")
        if self._result is not None:
            return copy.deepcopy(self._result)
        self._stop.set()
        self._thread.join(timeout=self.stop_timeout_seconds)
        blocked = self._thread.is_alive()
        if not blocked:
            self._sample()
        with self._lock:
            self._recording = False
            samples = copy.deepcopy(self._samples)
            errors = copy.deepcopy(self._errors)
        used = [s["used_bytes"] for s in samples]
        maxima = [s["max_bytes"] for s in samples if s["max_bytes"] is not None]
        self._result = {
            "scope": "whole_local_spark_jvm_heap",
            "source": "java.lang.management.MemoryMXBean.getHeapMemoryUsage",
            "status": "partial" if blocked or errors else ("complete" if samples else "no_samples"),
            "sampling_interval_seconds": self.interval_seconds,
            "observation_seconds": time.perf_counter() - self._start_time,
            "sample_count": len(samples), "error_count": len(errors),
            "reader_stop_timed_out": blocked,
            "sampled_peak_used_bytes": max(used) if used else None,
            "initial_used_bytes": used[0] if used else None,
            "final_used_bytes": used[-1] if used else None,
            "sampled_peak_committed_bytes": max(s["committed_bytes"] for s in samples) if samples else None,
            "max_heap_bytes": max(maxima) if maxima else None,
            "total_sampling_read_seconds": sum(s["read_seconds"] for s in samples),
            "samples": samples, "errors": errors,
            "interpretation": (
                "Sampled whole-local-JVM heap used bytes; may miss peaks and includes driver/executor "
                "and previously retained objects. Endpoint samples bracket the timed trial. "
                "Not process RSS, Python memory, per-task memory, or remote executor memory. "
                "No forced GC; polling overhead is not subtracted from runtime."
            ),
        }
        return copy.deepcopy(self._result)
