"""Fixed upper bounds for resident records, locks, waiters and estimated bytes."""

from __future__ import annotations

import dataclasses
from typing import Dict


class BudgetExceeded(RuntimeError):
    def __init__(self, resource: str, limit: int, actual: int):
        super().__init__(
            f"memory budget exceeded for {resource}: actual={actual}, limit={limit}"
        )
        self.resource = resource
        self.limit = limit
        self.actual = actual


@dataclasses.dataclass(frozen=True)
class MemoryBudget:
    max_records: int = 4096
    max_locks: int = 1024
    max_waiters: int = 256
    max_state_bytes: int = 8 * 1024 * 1024
    max_key_bytes: int = 256
    max_payload_canonical_bytes: int = 256 * 1024
    max_result_bytes: int = 256 * 1024

    def __post_init__(self) -> None:
        for name in (
            "max_records",
            "max_locks",
            "max_waiters",
            "max_state_bytes",
            "max_key_bytes",
            "max_payload_canonical_bytes",
            "max_result_bytes",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")


@dataclasses.dataclass
class MemorySnapshot:
    records: int = 0
    locks: int = 0
    waiters: int = 0
    record_bytes: int = 0
    lock_bytes: int = 0
    waiter_bytes: int = 0

    @property
    def total_bytes(self) -> int:
        return self.record_bytes + self.lock_bytes + self.waiter_bytes

    def within(self, budget: MemoryBudget) -> bool:
        return (
            self.records <= budget.max_records
            and self.locks <= budget.max_locks
            and self.waiters <= budget.max_waiters
            and self.total_bytes <= budget.max_state_bytes
        )

    def limits(self, budget: MemoryBudget) -> Dict[str, int]:
        return {
            "max_records": budget.max_records,
            "max_locks": budget.max_locks,
            "max_waiters": budget.max_waiters,
            "max_state_bytes": budget.max_state_bytes,
        }

    def to_dict(self, budget: MemoryBudget | None = None) -> Dict[str, object]:
        data = {
            "records": self.records,
            "locks": self.locks,
            "waiters": self.waiters,
            "record_bytes": self.record_bytes,
            "lock_bytes": self.lock_bytes,
            "waiter_bytes": self.waiter_bytes,
            "total_bytes": self.total_bytes,
        }
        if budget is not None:
            data["limits"] = self.limits(budget)
            data["within_budget"] = self.within(budget)
        return data
