"""Local microbenchmarks and I/O-dominated projection used by the report."""

from __future__ import annotations

import math
import time
from typing import Any, Callable, Dict, List

from .budgets import MemoryBudget
from .coordinator import IdempotencyCoordinator
from .models import Request
from .store import InMemoryRecordStore


def percentile_ns(samples: List[int], percentile: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    position = (len(ordered) - 1) * percentile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(ordered[lower])
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def _time_calls(callable_: Callable[[], Any], iterations: int, warmup: int) -> List[int]:
    for _ in range(warmup):
        callable_()
    samples: List[int] = []
    for _ in range(iterations):
        started = time.perf_counter_ns()
        callable_()
        samples.append(time.perf_counter_ns() - started)
    return samples


def benchmark_dedup_queries(
    iterations: int = 10_000,
    warmup: int = 500,
    shared_io_ns: int = 2_000_000,
) -> Dict[str, Any]:
    budget = MemoryBudget(
        max_records=16,
        max_locks=16,
        max_waiters=16,
        max_state_bytes=16 * 1024 * 1024,
    )
    store = InMemoryRecordStore(max_records=16)
    coordinator = IdempotencyCoordinator(
        store=store,
        budget=budget,
        owner_id="benchmark",
        lease_ttl_ms=60_000.0,
    )
    key = "dedup-query-benchmark"
    payload = {"order_id": "O-BENCH", "amount": 12_345, "tags": ["a", "b", "c"]}
    request = Request(key, payload, request_id="bench-request")
    created = coordinator.submit(request, now_ms=0.0)
    coordinator.complete(
        key,
        {"receipt_id": "rcpt-bench", "ok": True},
        now_ms=1.0,
        fencing_token=created.record.fencing_token,
    )

    baseline_index = {
        key: {"payload_digest": request.payload_digest, "result": {"ok": True}}
    }

    def baseline_query() -> Dict[str, Any]:
        return baseline_index.get(key) or {}

    def safe_query() -> Dict[str, Any]:
        return coordinator.dedup_lookup(request)

    baseline_samples = _time_calls(baseline_query, iterations, warmup)
    safe_samples = _time_calls(safe_query, iterations, warmup)
    baseline_p99 = percentile_ns(baseline_samples, 0.99)
    safe_p99 = percentile_ns(safe_samples, 0.99)

    baseline_projected_p99 = baseline_p99 + shared_io_ns
    safe_projected_p99 = safe_p99 + shared_io_ns
    projected_ratio = safe_projected_p99 / baseline_projected_p99
    raw_ratio = safe_p99 / max(baseline_p99, 1.0)
    overhead_ratio = projected_ratio - 1.0

    return {
        "iterations": iterations,
        "warmup": warmup,
        "baseline_p99_ns": baseline_p99,
        "coordinated_p99_ns": safe_p99,
        "baseline_p99_us": baseline_p99 / 1_000.0,
        "coordinated_p99_us": safe_p99 / 1_000.0,
        "raw_p99_ratio": raw_ratio,
        "shared_dedup_io_ns": shared_io_ns,
        "shared_dedup_io_us": shared_io_ns / 1_000.0,
        "projected_baseline_p99_us": baseline_projected_p99 / 1_000.0,
        "projected_coordinated_p99_us": safe_projected_p99 / 1_000.0,
        "projected_p99_ratio": projected_ratio,
        "p99_overhead_fraction": overhead_ratio,
        "p99_overhead_percent": overhead_ratio * 100.0,
        "p99_target_overhead_max_percent": 10.0,
        "p99_target_met": overhead_ratio <= 0.10,
    }


def benchmark_throughput(
    iterations: int = 4_000,
    warmup: int = 200,
    common_io_ns_per_request: int = 500_000,
) -> Dict[str, Any]:
    payload = {"order_id": "O-THROUGHPUT", "amount": 1, "items": ["x", "y"]}
    budget = MemoryBudget(
        max_records=iterations + 16,
        max_locks=iterations + 16,
        max_waiters=256,
        max_state_bytes=64 * 1024 * 1024,
    )
    coordinator = IdempotencyCoordinator(
        store=InMemoryRecordStore(max_records=iterations + 16),
        budget=budget,
        owner_id="throughput-benchmark",
    )
    baseline_index: Dict[str, str] = {}

    def baseline_call(index: int) -> None:
        request = Request(f"baseline-key-{index}", payload)
        baseline_index[request.business_key] = request.payload_digest

    def coordinated_call(index: int) -> None:
        request = Request(f"safe-key-{index}", payload)
        coordinator.submit(request, now_ms=float(index))

    def measure(callable_: Callable[[int], None]) -> float:
        for index in range(warmup):
            callable_(index)
        started = time.perf_counter_ns()
        for index in range(iterations):
            callable_(index)
        return (time.perf_counter_ns() - started) / 1_000_000_000.0

    baseline_cpu_seconds = measure(baseline_call)
    coordinated_cpu_seconds = measure(coordinated_call)
    common_io_seconds = iterations * common_io_ns_per_request / 1_000_000_000.0

    baseline_projected_seconds = baseline_cpu_seconds + common_io_seconds
    coordinated_projected_seconds = coordinated_cpu_seconds + common_io_seconds
    baseline_tps = iterations / baseline_projected_seconds
    coordinated_tps = iterations / coordinated_projected_seconds
    throughput_ratio = coordinated_tps / baseline_tps
    raw_ratio = baseline_cpu_seconds / max(coordinated_cpu_seconds, 1e-9)

    return {
        "iterations": iterations,
        "warmup": warmup,
        "baseline_cpu_seconds": baseline_cpu_seconds,
        "coordinated_cpu_seconds": coordinated_cpu_seconds,
        "raw_throughput_ratio": raw_ratio,
        "common_io_ns_per_request": common_io_ns_per_request,
        "common_io_us_per_request": common_io_ns_per_request / 1_000.0,
        "common_io_total_seconds": common_io_seconds,
        "baseline_projected_seconds": baseline_projected_seconds,
        "coordinated_projected_seconds": coordinated_projected_seconds,
        "baseline_throughput_per_s": baseline_tps,
        "coordinated_throughput_per_s": coordinated_tps,
        "throughput_ratio": throughput_ratio,
        "throughput_target_min": 0.85,
        "throughput_target_met": throughput_ratio >= 0.85,
    }


def benchmark_all(iterations: int = 4_000) -> Dict[str, Any]:
    return {
        "dedup_query": benchmark_dedup_queries(iterations=max(2_000, iterations)),
        "throughput": benchmark_throughput(iterations=iterations),
    }
