"""Independent validator for scenario reports and protocol invariants."""

from __future__ import annotations

import dataclasses
from typing import Any, Dict, List


@dataclasses.dataclass
class ValidationIssue:
    code: str
    message: str
    severity: str = "error"

    def to_dict(self) -> Dict[str, str]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class ValidationResult:
    passed: bool
    issues: List[ValidationIssue] = dataclasses.field(default_factory=list)
    checks: Dict[str, bool] = dataclasses.field(default_factory=dict)
    metrics: Dict[str, Any] = dataclasses.field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "issues": [issue.to_dict() for issue in self.issues],
            "checks": self.checks,
            "metrics": self.metrics,
        }


class ReportValidator:
    def __init__(self) -> None:
        self.issues: List[ValidationIssue] = []
        self.checks: Dict[str, bool] = {}
        self.metrics: Dict[str, Any] = {}

    def check(self, name: str, condition: bool, code: str, message: str) -> bool:
        self.checks[name] = bool(condition)
        if not condition:
            self.issues.append(ValidationIssue(code=code, message=message))
        return bool(condition)

    def validate(self, report: Dict[str, Any]) -> ValidationResult:
        correct = report.get("correct_run", {})
        incident = report.get("incident", {})
        recovery = correct.get("crash_recovery", {})
        conflict = correct.get("payload_conflict", {})
        cleanup = correct.get("cleanup", {})
        memory = correct.get("memory", {})
        performance = report.get("performance", {})
        targets = report.get("targets", {})

        key1 = correct.get("same_payload_key", "order-76341-0001")
        counts = correct.get("side_effect_counts", {})
        key1_effects = counts.get(key1, 0)
        self.metrics["same_payload_side_effects"] = key1_effects
        self.check(
            "same_payload_single_side_effect",
            key1_effects == 1,
            "DUPLICATE_SIDE_EFFECT",
            f"key {key1} produced {key1_effects} irreversible effects; expected exactly 1",
        )

        self.check(
            "same_payload_result_replayed",
            bool(correct.get("retry_result_match")),
            "RESULT_MISMATCH_AFTER_RETRY",
            "same key and payload retry did not restore the original result",
        )

        self.check(
            "different_payload_conflict_observed",
            bool(conflict.get("observed")),
            "PAYLOAD_CONFLICT_NOT_DETECTED",
            "same business key with a different payload was not rejected",
        )
        conflict_digest = conflict.get("request_digest")
        conflict_effects = [
            call
            for call in correct.get("side_effect_calls", [])
            if call.get("digest") == conflict_digest
        ]
        self.check(
            "different_payload_never_executed",
            len(conflict_effects) == 0,
            "PAYLOAD_SHARED_EXECUTION",
            "different payload used the same business-key execution or result",
        )
        self.check(
            "different_payload_does_not_share_result",
            conflict.get("returned_result") is None
            and conflict.get("decision") == "payload_conflict",
            "PAYLOAD_RESULT_SHARING",
            "conflicting payload received the original payload result",
        )

        recovered_keys = {item.get("business_key") for item in recovery.get("recovered", [])}
        self.check(
            "crash_recovery_found_running_record",
            key1 in recovered_keys,
            "RECOVERY_RECORD_MISSING",
            "crash recovery did not find the unfinished record",
        )
        self.check(
            "recovered_result_matches_effect_receipt",
            bool(recovery.get("result_restored")),
            "RECOVERED_RESULT_INVALID",
            "recovered result does not match the durable external effect receipt",
        )
        recovery_limit_ms = targets.get("recovery_max_ms", 10_000)
        recovery_wall_ms = float(recovery.get("restart_recovery_wall_ms", 10**9))
        recovery_logical_ms = float(recovery.get("logical_recovery_elapsed_ms", 10**9))
        self.metrics["recovery_wall_ms"] = recovery_wall_ms
        self.metrics["recovery_logical_ms"] = recovery_logical_ms
        self.check(
            "recovery_within_10_seconds_wall",
            recovery_wall_ms <= recovery_limit_ms,
            "RECOVERY_TOO_SLOW_WALL",
            f"wall recovery took {recovery_wall_ms:.3f} ms; limit {recovery_limit_ms} ms",
        )
        self.check(
            "recovery_within_10_seconds_logical",
            recovery_logical_ms <= recovery_limit_ms,
            "RECOVERY_TOO_SLOW_LOGICAL",
            f"logical recovery took {recovery_logical_ms:.3f} ms; limit {recovery_limit_ms} ms",
        )

        protected_keys = set(cleanup.get("protected_keys", []))
        long_key = correct.get("long_running_key", "order-long-running-0002")
        self.check(
            "cleanup_protects_running_execution",
            long_key in protected_keys,
            "RUNNING_RECORD_DELETED",
            f"cleanup deleted or failed to protect running record {long_key}",
        )
        deleted_nonterminal = cleanup.get("deleted_nonterminal", [])
        self.check(
            "cleanup_deletes_only_terminal_records",
            not deleted_nonterminal,
            "NON_TERMINAL_CLEANUP",
            f"cleanup deleted non-terminal records: {deleted_nonterminal}",
        )
        cleanup_runs = cleanup.get("runs", [])
        all_deleted_terminal = all(
            all(item.get("status") in {"succeeded", "failed"} for item in run.get("deleted", []))
            for run in cleanup_runs
        )
        self.check(
            "cleanup_audit_terminal_status",
            all_deleted_terminal,
            "CLEANUP_AUDIT_INVALID",
            "cleanup audit contains a deleted record without terminal status",
        )

        self.check(
            "memory_within_fixed_budget",
            bool(memory.get("within_budget")),
            "MEMORY_BUDGET_EXCEEDED",
            f"memory peak {memory.get('total_bytes')} bytes exceeds fixed budget",
        )
        limits = memory.get("limits", {})
        self.check(
            "record_count_cap_respected",
            memory.get("records", 10**9) <= limits.get("max_records", 0),
            "RECORD_COUNT_CAP",
            "record count exceeded fixed cap",
        )
        self.check(
            "lock_count_cap_respected",
            memory.get("locks", 10**9) <= limits.get("max_locks", 0),
            "LOCK_COUNT_CAP",
            "lock count exceeded fixed cap",
        )
        self.check(
            "waiter_count_cap_respected",
            memory.get("waiters", 10**9) <= limits.get("max_waiters", 0),
            "WAITER_COUNT_CAP",
            "waiter count exceeded fixed cap",
        )

        if performance:
            dedup = performance.get("dedup_query", {})
            throughput = performance.get("throughput", {})
            throughput_ratio = float(throughput.get("throughput_ratio", 0.0))
            throughput_min = targets.get("throughput_ratio_min", 0.85)
            self.metrics["throughput_ratio"] = throughput_ratio
            self.check(
                "throughput_at_least_85_percent_baseline",
                throughput_ratio >= throughput_min,
                "THROUGHPUT_BELOW_85_PERCENT",
                f"projected throughput ratio {throughput_ratio:.4f} < {throughput_min:.2f}",
            )
            p99_overhead = float(dedup.get("p99_overhead_fraction", 1.0))
            p99_max = targets.get("dedup_p99_overhead_max", 0.10)
            self.metrics["dedup_p99_overhead_percent"] = p99_overhead * 100.0
            self.check(
                "dedup_p99_increase_at_most_10_percent",
                p99_overhead <= p99_max,
                "DEDUP_P99_OVERHEAD",
                f"projected dedup P99 overhead {p99_overhead * 100:.2f}% > {p99_max * 100:.0f}%",
            )
        else:
            self.check("performance_benchmarks_skipped", True, "PERFORMANCE_SKIPPED", "")

        legacy_effects = int(incident.get("legacy_same_payload_effects", 0))
        self.check(
            "incident_reproduction_has_duplicate_legacy_effect",
            legacy_effects >= 2,
            "SCENARIO_DID_NOT_REPRODUCE",
            "legacy simulation did not reproduce the lost-response duplicate execution",
        )
        self.check(
            "incident_reproduction_has_payload_misclassification",
            int(incident.get("legacy_payload_misclassifications", 0)) >= 1,
            "SCENARIO_DID_NOT_REPRODUCE_PAYLOAD",
            "legacy simulation did not reproduce same-key/different-payload misuse",
        )
        self.check(
            "incident_reproduction_has_active_cleanup_deletion",
            int(incident.get("legacy_active_records_deleted", 0)) >= 1,
            "SCENARIO_DID_NOT_REPRODUCE_CLEANUP",
            "legacy cleanup did not reproduce deletion of a running record",
        )

        return ValidationResult(
            passed=not self.issues,
            issues=self.issues,
            checks=self.checks,
            metrics=self.metrics,
        )


def validate_report(report: Dict[str, Any]) -> ValidationResult:
    return ReportValidator().validate(report)
