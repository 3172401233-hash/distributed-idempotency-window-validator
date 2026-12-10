"""Cross-region idempotency window reference implementation and validator."""

from .budgets import BudgetExceeded, MemoryBudget, MemorySnapshot
from .coordinator import IdempotencyCoordinator
from .fingerprint import canonical_payload_bytes, payload_digest, stable_effect_id
from .models import (
    CleanupReport,
    Decision,
    IdempotencyRecord,
    RecordStatus,
    RecoveryReport,
    Request,
    RequestOutcome,
    WaitTicket,
)
from .scenario import run_scenario
from .store import DurableEffectRegistry, InMemoryRecordStore, JournaledRecordStore
from .validator import ValidationResult, validate_report

__version__ = "1.0.0"

__all__ = [
    "BudgetExceeded",
    "CleanupReport",
    "Decision",
    "DurableEffectRegistry",
    "IdempotencyCoordinator",
    "IdempotencyRecord",
    "InMemoryRecordStore",
    "JournaledRecordStore",
    "MemoryBudget",
    "MemorySnapshot",
    "RecordStatus",
    "RecoveryReport",
    "Request",
    "RequestOutcome",
    "ValidationResult",
    "WaitTicket",
    "canonical_payload_bytes",
    "payload_digest",
    "run_scenario",
    "stable_effect_id",
    "validate_report",
]
