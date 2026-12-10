"""Deterministic cross-region partition, restart and cleanup incident."""

from __future__ import annotations

import time
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Dict, List, Optional

from .budgets import MemoryBudget
from .coordinator import IdempotencyCoordinator
from .legacy import LegacyWindow
from .models import Decision, Request
from .performance import benchmark_all
from .store import DurableEffectRegistry, JournaledRecordStore

SAME_PAYLOAD_KEY = "order-76341-0001"
LONG_RUNNING_KEY = "order-long-running-0002"
OLD_COMPLETED_KEY = "order-old-completed-0003"

PAYLOAD_V1 = {
    "order_id": "O-76341-1",
    "amount_minor_units": 10_000,
    "currency": "CNY",
    "items": ["idempotency-service"],
}
PAYLOAD_V2_DIFFERENT = {
    "order_id": "O-76341-1",
    "amount_minor_units": 20_000,
    "currency": "CNY",
    "items": ["idempotency-service-upgrade"],
}


def _timeline_event(events: List[Dict[str, Any]], at_ms: float, kind: str, **details: Any) -> Dict[str, Any]:
    event = {"seq": len(events) + 1, "at_ms": at_ms, "kind": kind, **details}
    events.append(event)
    return event


def _run_legacy_incident(events: List[Dict[str, Any]]) -> Dict[str, Any]:
    legacy = LegacyWindow(window_ms=30_000.0)

    first = legacy.request(SAME_PAYLOAD_KEY, PAYLOAD_V1, now_ms=0.0, region_id="region-a-old")
    _timeline_event(
        events,
        0.0,
        "legacy_old_region_effect",
        region="region-a-old",
        decision=first["decision"],
        effect_token=first["effect_token"],
        side_effect_count=len(legacy.side_effect_calls),
    )
    _timeline_event(
        events,
        45.0,
        "legacy_response_lost",
        reason="external effect completed but response was lost during partition",
    )

    legacy.restart()
    _timeline_event(
        events,
        100.0,
        "legacy_rolling_restart",
        restart_count=legacy.restart_count,
        resident_records_after_restart=len(legacy.records),
        reason="regional in-memory dedup window was not durably replicated",
    )

    retry = legacy.request(SAME_PAYLOAD_KEY, PAYLOAD_V1, now_ms=120.0, region_id="region-b-new")
    _timeline_event(
        events,
        120.0,
        "legacy_new_region_duplicate_effect",
        region="region-b-new",
        decision=retry["decision"],
        effect_token=retry["effect_token"],
        side_effect_count=len(legacy.side_effect_calls),
    )

    conflicting = legacy.request(
        SAME_PAYLOAD_KEY, PAYLOAD_V2_DIFFERENT, now_ms=200.0, region_id="region-b-new"
    )
    _timeline_event(
        events,
        200.0,
        "legacy_different_payload_misclassified",
        region="region-b-new",
        decision=conflicting["decision"],
        returned_effect_token=conflicting["effect_token"],
        misclassification_count=len(legacy.misclassified_payloads),
    )

    legacy.add_active_record(LONG_RUNNING_KEY, now_ms=0.0)
    deleted = legacy.cleanup(now_ms=60_000.0)
    _timeline_event(
        events,
        60_000.0,
        "legacy_cleanup_deleted_running",
        deleted=deleted,
        deleted_active=legacy.deleted_active_records,
    )

    return {
        "implementation": "key-only regional memory window",
        "legacy_same_payload_effects": sum(
            1 for token in legacy.side_effect_calls if SAME_PAYLOAD_KEY in token
        ),
        "legacy_total_effects": len(legacy.side_effect_calls),
        "legacy_side_effect_tokens": legacy.side_effect_calls,
        "legacy_payload_misclassifications": len(legacy.misclassified_payloads),
        "legacy_misclassified_payloads": legacy.misclassified_payloads,
        "legacy_active_records_deleted": len(legacy.deleted_active_records),
        "legacy_deleted_active_keys": legacy.deleted_active_records,
        "legacy_cleanup_deleted": deleted,
    }


def run_scenario(include_performance: bool = True, benchmark_iterations: int = 4_000) -> Dict[str, Any]:
    events: List[Dict[str, Any]] = []
    incident = _run_legacy_incident(events)

    side_effect_calls: List[Dict[str, Any]] = []

    def simulated_side_effect(business_key: str, digest: str) -> Dict[str, Any]:
        call = {"business_key": business_key, "digest": digest}
        side_effect_calls.append(call)
        return {
            "receipt_id": "rcpt-" + digest[:24],
            "business_key": business_key,
            "irreversible_side_effect": True,
        }

    with TemporaryDirectory(prefix="idempotency-window-") as temporary_directory:
        directory = Path(temporary_directory)
        record_journal = directory / "records.jsonl"
        effect_journal = directory / "effects.jsonl"
        budget = MemoryBudget(
            max_records=32,
            max_locks=32,
            max_waiters=16,
            max_state_bytes=2 * 1024 * 1024,
        )

        store_a = JournaledRecordStore(record_journal, max_records=budget.max_records)
        effects_a = DurableEffectRegistry(effect_journal)
        coordinator_a = IdempotencyCoordinator(
            store=store_a,
            effects=effects_a,
            budget=budget,
            owner_id="region-a-proc-1",
            lease_ttl_ms=1_000.0,
            retention_ms=30_000.0,
        )

        old_request = Request(OLD_COMPLETED_KEY, {"job": "window-compaction", "version": 1})
        old_outcome = coordinator_a.submit(old_request, now_ms=0.0)
        _timeline_event(
            events,
            0.0,
            "correct_durable_claim",
            key=OLD_COMPLETED_KEY,
            fencing_token=old_outcome.record.fencing_token,
            journal=str(record_journal.name),
        )
        old_executed = coordinator_a.invoke_effect(old_outcome, 5.0, simulated_side_effect)
        coordinator_a.complete_effect(
            OLD_COMPLETED_KEY,
            old_executed,
            now_ms=10.0,
            fencing_token=old_outcome.record.fencing_token,
        )
        _timeline_event(
            events,
            10.0,
            "correct_completed_record",
            key=OLD_COMPLETED_KEY,
            receipt_id=old_executed["receipt"]["receipt_id"],
        )

        request_v1 = Request(SAME_PAYLOAD_KEY, PAYLOAD_V1, request_id="client-request-1")
        outcome_v1 = coordinator_a.submit(request_v1, now_ms=20.0)
        _timeline_event(
            events,
            20.0,
            "correct_durable_claim",
            key=SAME_PAYLOAD_KEY,
            payload_digest=request_v1.payload_digest,
            effect_id=request_v1.effect_id,
            fencing_token=outcome_v1.record.fencing_token,
        )
        coordinator_a.mark_running(
            SAME_PAYLOAD_KEY,
            now_ms=30.0,
            fencing_token=outcome_v1.record.fencing_token,
        )
        _timeline_event(events, 30.0, "correct_running", key=SAME_PAYLOAD_KEY)

        executed_v1 = coordinator_a.invoke_effect(
            outcome_v1, now_ms=40.0, side_effect=simulated_side_effect
        )
        receipt_v1 = executed_v1["receipt"]
        _timeline_event(
            events,
            40.0,
            "correct_external_effect_applied",
            key=SAME_PAYLOAD_KEY,
            effect_id=receipt_v1["effect_id"],
            receipt_id=receipt_v1["receipt_id"],
            invoked=executed_v1["invoked"],
            total_side_effect_calls=len(side_effect_calls),
        )
        _timeline_event(
            events,
            45.0,
            "correct_response_lost_before_completion",
            key=SAME_PAYLOAD_KEY,
            status_left_as="running",
        )

        regional_cache: Dict[str, Any] = {}
        _timeline_event(
            events,
            100.0,
            "regional_cache_stale_miss",
            key=SAME_PAYLOAD_KEY,
            regional_cache_hit=SAME_PAYLOAD_KEY in regional_cache,
            authoritative_store="shared append-only idempotency journal",
        )

        recovery_started = time.perf_counter()
        store_b = JournaledRecordStore(record_journal, max_records=budget.max_records)
        effects_b = DurableEffectRegistry(effect_journal)
        coordinator_b = IdempotencyCoordinator(
            store=store_b,
            effects=effects_b,
            budget=budget,
            owner_id="region-b-proc-2",
            lease_ttl_ms=30_000.0,
            retention_ms=30_000.0,
        )
        recovery = coordinator_b.recover_active(now_ms=120.0)
        restart_recovery_wall_ms = (time.perf_counter() - recovery_started) * 1_000.0
        recovered_key1 = next(
            item for item in recovery.recovered if item["business_key"] == SAME_PAYLOAD_KEY
        )
        _timeline_event(
            events,
            120.0,
            "correct_crash_recovery",
            key=SAME_PAYLOAD_KEY,
            recovered_from="durable_effect_receipt",
            recovery_wall_ms=recovery.wall_ms,
            logical_age_ms=recovered_key1["age_ms"],
        )

        retry_request = Request(
            SAME_PAYLOAD_KEY, PAYLOAD_V1, request_id="client-retry-after-failover"
        )
        retry_outcome = coordinator_b.submit(retry_request, now_ms=200.0)
        retry_result_match = (
            retry_outcome.decision == Decision.REPLAY_RESULT
            and retry_outcome.result == receipt_v1["result"]
        )
        _timeline_event(
            events,
            200.0,
            "correct_same_payload_retry",
            key=SAME_PAYLOAD_KEY,
            decision=retry_outcome.decision.value,
            result_match=retry_result_match,
            side_effect_calls=len(side_effect_calls),
        )

        reload_started = time.perf_counter()
        store_c = JournaledRecordStore(record_journal, max_records=budget.max_records)
        effects_c = DurableEffectRegistry(effect_journal)
        coordinator_c = IdempotencyCoordinator(
            store=store_c,
            effects=effects_c,
            budget=budget,
            owner_id="region-c-proc-3",
            lease_ttl_ms=1_000.0,
            retention_ms=30_000.0,
        )
        reload_outcome = coordinator_c.submit(
            Request(SAME_PAYLOAD_KEY, PAYLOAD_V1, request_id="after-second-restart"),
            now_ms=250.0,
        )
        completed_result_restored = (
            reload_outcome.decision == Decision.REPLAY_RESULT
            and reload_outcome.result == receipt_v1["result"]
        )
        reload_wall_ms = (time.perf_counter() - reload_started) * 1_000.0
        _timeline_event(
            events,
            250.0,
            "correct_completed_result_reloaded",
            key=SAME_PAYLOAD_KEY,
            decision=reload_outcome.decision.value,
            restored=completed_result_restored,
            reload_wall_ms=reload_wall_ms,
        )

        conflicting_request = Request(
            SAME_PAYLOAD_KEY,
            PAYLOAD_V2_DIFFERENT,
            request_id="same-key-different-payload",
        )
        conflict_outcome = coordinator_b.submit(conflicting_request, now_ms=300.0)
        payload_conflict = {
            "observed": conflict_outcome.decision == Decision.PAYLOAD_CONFLICT,
            "decision": conflict_outcome.decision.value,
            "request_digest": conflicting_request.payload_digest,
            "existing_digest": conflict_outcome.conflict_digest,
            "returned_result": conflict_outcome.result,
            "reason": conflict_outcome.reason,
        }
        _timeline_event(
            events,
            300.0,
            "correct_payload_conflict_rejected",
            key=SAME_PAYLOAD_KEY,
            request_digest=conflicting_request.payload_digest,
            existing_digest=conflict_outcome.conflict_digest,
        )

        long_request = Request(
            LONG_RUNNING_KEY,
            {"job": "monthly-reconcile", "shard": 7, "duration_estimate_ms": 120_000},
        )
        long_outcome = coordinator_b.submit(long_request, now_ms=400.0)
        coordinator_b.mark_running(
            LONG_RUNNING_KEY, now_ms=410.0, fencing_token=long_outcome.record.fencing_token
        )
        coordinator_b.heartbeat(
            LONG_RUNNING_KEY,
            now_ms=59_000.0,
            fencing_token=long_outcome.record.fencing_token,
            ttl_ms=30_000.0,
        )
        waiter_a = coordinator_b.submit(
            Request(LONG_RUNNING_KEY, long_request.payload, waiter_id="waiter-alpha"),
            now_ms=59_000.0,
        )
        waiter_b = coordinator_b.submit(
            Request(LONG_RUNNING_KEY, long_request.payload, waiter_id="waiter-beta"),
            now_ms=59_100.0,
        )
        coordinator_b.observe_memory()
        _timeline_event(
            events,
            59_100.0,
            "correct_bounded_waiters",
            key=LONG_RUNNING_KEY,
            waiter_decisions=[waiter_a.decision.value, waiter_b.decision.value],
            waiter_count=len(coordinator_b.waiters),
        )

        cleanup_first = coordinator_b.cleanup(now_ms=60_000.0, retention_ms=30_000.0)
        coordinator_b.observe_memory()
        _timeline_event(
            events,
            60_000.0,
            "correct_cleanup_preserves_running",
            deleted=[item["business_key"] for item in cleanup_first.deleted],
            protected=[item["business_key"] for item in cleanup_first.protected],
        )

        long_record = coordinator_b.store.get(LONG_RUNNING_KEY)
        long_executed = coordinator_b.invoke_effect(
            long_record, now_ms=61_000.0, side_effect=simulated_side_effect
        )
        coordinator_b.complete_effect(
            LONG_RUNNING_KEY,
            long_executed,
            now_ms=61_000.0,
            fencing_token=long_record.fencing_token,
        )
        waiters_after_completion = len(coordinator_b.waiters)
        _timeline_event(
            events,
            61_000.0,
            "correct_long_execution_completed",
            key=LONG_RUNNING_KEY,
            waiters_remaining=waiters_after_completion,
        )

        cleanup_second = coordinator_b.cleanup(now_ms=95_000.0, retention_ms=30_000.0)
        coordinator_b.observe_memory()
        _timeline_event(
            events,
            95_000.0,
            "correct_cleanup_after_terminal_retention",
            deleted=[item["business_key"] for item in cleanup_second.deleted],
            protected=[item["business_key"] for item in cleanup_second.protected],
        )

        counts: Dict[str, int] = {}
        for call in side_effect_calls:
            counts[call["business_key"]] = counts.get(call["business_key"], 0) + 1

        cleanup_runs = [cleanup_first.to_dict(), cleanup_second.to_dict()]
        protected_keys = [
            item["business_key"]
            for run in cleanup_runs
            for item in run["protected"]
        ]
        deleted_nonterminal = [
            item
            for run in cleanup_runs
            for item in run["deleted"]
            if item.get("status") not in {"succeeded", "failed"}
        ]
        memory = coordinator_b.peak.to_dict(budget)

        correct_run: Dict[str, Any] = {
            "same_payload_key": SAME_PAYLOAD_KEY,
            "long_running_key": LONG_RUNNING_KEY,
            "old_completed_key": OLD_COMPLETED_KEY,
            "events": events,
            "side_effect_calls": side_effect_calls,
            "side_effect_counts": counts,
            "retry_result_match": retry_result_match,
            "payload_conflict": payload_conflict,
            "crash_recovery": {
                "recovered": recovery.recovered,
                "retried": recovery.retried,
                "pending": recovery.pending,
                "failures": recovery.failures,
                "recovery_state_machine_wall_ms": recovery.wall_ms,
                "restart_recovery_wall_ms": restart_recovery_wall_ms,
                "logical_recovery_elapsed_ms": recovered_key1["age_ms"],
                "result_restored": bool(
                    recovered_key1["restored_result"] == receipt_v1["result"]
                ),
                "completed_result_restored_after_second_restart": completed_result_restored,
                "second_reload_wall_ms": reload_wall_ms,
            },
            "cleanup": {
                "runs": cleanup_runs,
                "protected_keys": protected_keys,
                "deleted_nonterminal": deleted_nonterminal,
            },
            "memory": memory,
            "metrics": coordinator_b.metrics.to_dict(),
            "waiters_after_completion": waiters_after_completion,
            "journal_files": {
                "records": str(record_journal),
                "effects": str(effect_journal),
            },
        }

    performance = benchmark_all(iterations=benchmark_iterations) if include_performance else {}

    return {
        "scenario": "cross-region-idempotency-window",
        "description": (
            "Partition and rolling restart reproduce lost response, stale regional "
            "dedup, same-key/different-payload retry and unsafe window cleanup."
        ),
        "targets": {
            "recovery_max_ms": 10_000.0,
            "throughput_ratio_min": 0.85,
            "dedup_p99_overhead_max": 0.10,
            "memory_max_records": budget.max_records,
            "memory_max_locks": budget.max_locks,
            "memory_max_waiters": budget.max_waiters,
            "memory_max_bytes": budget.max_state_bytes,
        },
        "incident": incident,
        "correct_run": correct_run,
        "performance": performance,
    }
