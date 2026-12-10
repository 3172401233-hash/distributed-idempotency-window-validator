"""Synchronous, thread-safe idempotency coordination state machine."""

from __future__ import annotations

import copy
import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Union

from .budgets import BudgetExceeded, MemoryBudget, MemorySnapshot
from .models import (
    CleanupReport,
    Decision,
    IdempotencyRecord,
    RecordStatus,
    RecoveryReport,
    Request,
    RequestOutcome,
)
from .registries import LockRegistry, WaiterRegistry
from .store import DurableEffectRegistry, InMemoryRecordStore

SideEffect = Callable[[str, str], Dict[str, Any]]


class FencingError(RuntimeError):
    pass


@dataclass
class CoordinatorMetrics:
    requests_seen: int = 0
    created: int = 0
    completed: int = 0
    replays: int = 0
    in_flight: int = 0
    payload_conflicts: int = 0
    recovered: int = 0
    retried_after_miss: int = 0
    cleanup_deleted: int = 0
    waiters_registered: int = 0
    waiters_notified: int = 0
    budget_rejections: int = 0

    def to_dict(self) -> Dict[str, int]:
        return dict(self.__dict__)


class IdempotencyCoordinator:
    def __init__(
        self,
        store: Optional[InMemoryRecordStore] = None,
        effects: Optional[DurableEffectRegistry] = None,
        budget: Optional[MemoryBudget] = None,
        owner_id: str = "coordinator-1",
        lease_ttl_ms: float = 5_000.0,
        retention_ms: float = 300_000.0,
    ):
        self.budget = budget if budget is not None else MemoryBudget()
        self.store = store if store is not None else InMemoryRecordStore(
            max_records=self.budget.max_records
        )
        self.effects = effects if effects is not None else DurableEffectRegistry()
        self.owner_id = owner_id
        self.lease_ttl_ms = lease_ttl_ms
        self.retention_ms = retention_ms
        self.locks = LockRegistry(self.budget.max_locks)
        self.waiters = WaiterRegistry(self.budget.max_waiters)
        self.metrics = CoordinatorMetrics()
        self.peak = MemorySnapshot()
        self._state_lock = threading.RLock()

    def memory_snapshot(self) -> MemorySnapshot:
        with self._state_lock:
            return MemorySnapshot(
                records=len(self.store),
                locks=len(self.locks),
                waiters=len(self.waiters),
                record_bytes=self.store.estimated_bytes(),
                lock_bytes=self.locks.estimated_bytes(),
                waiter_bytes=self.waiters.estimated_bytes(),
            )

    def observe_memory(self) -> MemorySnapshot:
        snapshot = self.memory_snapshot()
        if snapshot.total_bytes > self.peak.total_bytes or snapshot.records > self.peak.records:
            self.peak = snapshot
        return snapshot

    def _current_state_bytes(self) -> int:
        return (
            self.store.estimated_bytes()
            + self.locks.estimated_bytes()
            + self.waiters.estimated_bytes()
        )

    def submit(
        self,
        request: Request,
        now_ms: float,
        waiter_id: Optional[str] = None,
    ) -> RequestOutcome:
        if not isinstance(request, Request):
            raise TypeError("request must be a Request instance")

        with self._state_lock:
            self.metrics.requests_seen += 1
            key = request.business_key
            waiter_id = waiter_id or request.waiter_id
            existing = self.store.get(key)

            key_bytes = len(key.encode("utf-8"))
            if key_bytes > self.budget.max_key_bytes:
                self.metrics.budget_rejections += 1
                raise BudgetExceeded("key_bytes", self.budget.max_key_bytes, key_bytes)
            if request.canonical_size > self.budget.max_payload_canonical_bytes:
                self.metrics.budget_rejections += 1
                raise BudgetExceeded(
                    "payload_canonical_bytes",
                    self.budget.max_payload_canonical_bytes,
                    request.canonical_size,
                )

            if existing is not None:
                if existing.payload_digest != request.payload_digest:
                    self.metrics.payload_conflicts += 1
                    return RequestOutcome(
                        decision=Decision.PAYLOAD_CONFLICT,
                        business_key=key,
                        payload_digest=request.payload_digest,
                        effect_id=request.effect_id,
                        record=existing,
                        conflict_digest=existing.payload_digest,
                        reason=(
                            "same business key carries a different payload fingerprint; "
                            "it cannot share the existing result"
                        ),
                    )

                if existing.status == RecordStatus.SUCCEEDED:
                    self.metrics.replays += 1
                    return RequestOutcome(
                        decision=Decision.REPLAY_RESULT,
                        business_key=key,
                        payload_digest=request.payload_digest,
                        effect_id=request.effect_id,
                        record=existing,
                        result=copy.deepcopy(existing.result),
                        reason="terminal succeeded record restored from durable state",
                    )

                if existing.status == RecordStatus.FAILED:
                    return RequestOutcome(
                        decision=Decision.FAILED,
                        business_key=key,
                        payload_digest=request.payload_digest,
                        effect_id=request.effect_id,
                        record=existing,
                        result=None,
                        reason=(existing.error or {}).get("message", "record failed"),
                    )

                self.metrics.in_flight += 1
                ticket = None
                if waiter_id is not None:
                    try:
                        ticket = self.waiters.register(
                            key,
                            waiter_id,
                            now_ms,
                            ttl_ms=self.lease_ttl_ms,
                        )
                        snapshot = self.memory_snapshot()
                        if snapshot.total_bytes > self.budget.max_state_bytes:
                            self.waiters.remove(ticket.ticket_id)
                            raise BudgetExceeded(
                                "state_bytes",
                                self.budget.max_state_bytes,
                                snapshot.total_bytes,
                            )
                        self.metrics.waiters_registered += 1
                    except BudgetExceeded:
                        self.metrics.budget_rejections += 1
                        raise
                return RequestOutcome(
                    decision=Decision.IN_FLIGHT,
                    business_key=key,
                    payload_digest=request.payload_digest,
                    effect_id=request.effect_id,
                    record=existing,
                    ticket=ticket,
                    reason=f"record is {existing.status.value}",
                )

            record_capacity = min(self.budget.max_records, self.store.max_records)
            if len(self.store) >= record_capacity:
                self.metrics.budget_rejections += 1
                raise BudgetExceeded("records", record_capacity, len(self.store))

            fencing_token = self.store.next_fencing_token()
            try:
                lock = self.locks.acquire(
                    key,
                    self.owner_id,
                    fencing_token,
                    now_ms,
                    self.lease_ttl_ms,
                )
            except BudgetExceeded:
                self.metrics.budget_rejections += 1
                raise
            if lock is None:
                raise FencingError(f"could not acquire logical lock for {key}")

            record = IdempotencyRecord(
                business_key=key,
                payload_digest=request.payload_digest,
                effect_id=request.effect_id,
                status=RecordStatus.CLAIMED,
                owner_id=self.owner_id,
                fencing_token=fencing_token,
                attempt=1,
                created_at_ms=now_ms,
                updated_at_ms=now_ms,
                lease_expires_at_ms=now_ms + self.lease_ttl_ms,
                heartbeat_at_ms=now_ms,
            )
            projected_bytes = self._current_state_bytes() + record.estimated_bytes()
            if projected_bytes > self.budget.max_state_bytes:
                self.locks.release(key, self.owner_id, fencing_token)
                self.metrics.budget_rejections += 1
                raise BudgetExceeded(
                    "state_bytes", self.budget.max_state_bytes, projected_bytes
                )

            try:
                self.store.put(record)
            except Exception:
                self.locks.release(key, self.owner_id, fencing_token)
                raise
            self.metrics.created += 1
            return RequestOutcome(
                decision=Decision.CREATED,
                business_key=key,
                payload_digest=request.payload_digest,
                effect_id=request.effect_id,
                record=record,
                reason="durable claim created before external side effect",
            )

    def _require_record(
        self,
        business_key: str,
        fencing_token: Optional[int] = None,
        owner_id: Optional[str] = None,
    ) -> IdempotencyRecord:
        record = self.store.get(business_key)
        if record is None:
            raise KeyError(f"unknown idempotency record: {business_key}")
        if fencing_token is not None and record.fencing_token != fencing_token:
            raise FencingError(
                f"stale fencing token for {business_key}: "
                f"expected {record.fencing_token}, got {fencing_token}"
            )
        if owner_id is not None and record.owner_id != owner_id:
            raise FencingError(
                f"stale owner for {business_key}: expected {record.owner_id}, got {owner_id}"
            )
        return record

    def mark_running(
        self,
        business_key: str,
        now_ms: float,
        fencing_token: Optional[int] = None,
        ttl_ms: Optional[float] = None,
    ) -> IdempotencyRecord:
        with self._state_lock:
            record = self._require_record(business_key, fencing_token)
            ttl = self.lease_ttl_ms if ttl_ms is None else ttl_ms
            record.status = RecordStatus.RUNNING
            record.attempt = max(record.attempt, 1)
            record.updated_at_ms = now_ms
            record.heartbeat_at_ms = now_ms
            record.lease_expires_at_ms = now_ms + ttl
            record.version += 1
            self.store.put(record)
            self.locks.acquire(
                business_key,
                record.owner_id,
                record.fencing_token,
                now_ms,
                ttl,
            )
            return copy.deepcopy(record)

    def heartbeat(
        self,
        business_key: str,
        now_ms: float,
        fencing_token: Optional[int] = None,
        ttl_ms: Optional[float] = None,
    ) -> IdempotencyRecord:
        with self._state_lock:
            record = self._require_record(business_key, fencing_token)
            if record.is_terminal:
                return copy.deepcopy(record)
            ttl = self.lease_ttl_ms if ttl_ms is None else ttl_ms
            record.heartbeat_at_ms = now_ms
            record.lease_expires_at_ms = now_ms + ttl
            record.updated_at_ms = now_ms
            record.version += 1
            self.store.put(record)
            self.locks.heartbeat(
                business_key, record.owner_id, record.fencing_token, now_ms, ttl
            )
            return copy.deepcopy(record)

    def invoke_effect(
        self,
        outcome_or_record: Union[RequestOutcome, IdempotencyRecord],
        now_ms: float,
        side_effect: SideEffect,
    ) -> Dict[str, Any]:
        if isinstance(outcome_or_record, RequestOutcome):
            if outcome_or_record.record is None:
                raise ValueError("outcome has no record")
            record = outcome_or_record.record
        else:
            record = outcome_or_record

        self.mark_running(record.business_key, now_ms, record.fencing_token)
        return self.effects.execute(
            record.effect_id,
            lambda: side_effect(record.business_key, record.payload_digest),
            now_ms=now_ms,
        )

    def complete(
        self,
        business_key: str,
        result: Dict[str, Any],
        now_ms: float,
        fencing_token: Optional[int] = None,
        retention_ms: Optional[float] = None,
    ) -> IdempotencyRecord:
        with self._state_lock:
            record = self._require_record(business_key, fencing_token)
            if not isinstance(result, dict):
                result = {"value": result}
            result_bytes = len(
                json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            )
            if result_bytes > self.budget.max_result_bytes:
                raise BudgetExceeded("result_bytes", self.budget.max_result_bytes, result_bytes)

            record.status = RecordStatus.SUCCEEDED
            record.result = copy.deepcopy(result)
            record.error = None
            record.terminal_at_ms = now_ms
            retention = self.retention_ms if retention_ms is None else retention_ms
            record.retention_until_ms = now_ms + retention
            record.updated_at_ms = now_ms
            record.version += 1
            self.store.put(record)
            self.locks.release(business_key, record.owner_id, record.fencing_token)
            notified = self.waiters.notify_key(business_key)
            self.metrics.waiters_notified += len(notified)
            self.waiters.remove_for_key(business_key)
            self.metrics.completed += 1
            return copy.deepcopy(record)

    def complete_effect(
        self,
        business_key: str,
        executed: Dict[str, Any],
        now_ms: float,
        fencing_token: Optional[int] = None,
    ) -> IdempotencyRecord:
        receipt = executed.get("receipt", executed)
        result = receipt.get("result", receipt)
        return self.complete(business_key, result, now_ms, fencing_token=fencing_token)

    def fail(
        self,
        business_key: str,
        error: Dict[str, Any],
        now_ms: float,
        fencing_token: Optional[int] = None,
    ) -> IdempotencyRecord:
        with self._state_lock:
            record = self._require_record(business_key, fencing_token)
            record.status = RecordStatus.FAILED
            record.error = copy.deepcopy(error)
            record.terminal_at_ms = now_ms
            record.retention_until_ms = now_ms + self.retention_ms
            record.updated_at_ms = now_ms
            record.version += 1
            self.store.put(record)
            self.locks.release(business_key, record.owner_id, record.fencing_token)
            self.waiters.notify_key(business_key)
            self.waiters.remove_for_key(business_key)
            return copy.deepcopy(record)

    def execute_claim(
        self,
        outcome: RequestOutcome,
        now_ms: float,
        side_effect: SideEffect,
    ) -> Dict[str, Any]:
        if outcome.decision != Decision.CREATED or outcome.record is None:
            raise ValueError("execute_claim requires a CREATED outcome")
        executed = self.invoke_effect(outcome, now_ms, side_effect)
        record = self.complete_effect(
            outcome.business_key,
            executed,
            now_ms,
            fencing_token=outcome.record.fencing_token,
        )
        return copy.deepcopy(record.result or {})

    def handle(
        self,
        request: Request,
        now_ms: float,
        side_effect: Optional[SideEffect] = None,
        waiter_id: Optional[str] = None,
    ) -> RequestOutcome:
        outcome = self.submit(request, now_ms, waiter_id=waiter_id)
        if outcome.decision == Decision.CREATED and side_effect is not None:
            result = self.execute_claim(outcome, now_ms, side_effect)
            return RequestOutcome(
                decision=Decision.COMPLETED,
                business_key=outcome.business_key,
                payload_digest=outcome.payload_digest,
                effect_id=outcome.effect_id,
                record=self.store.get(outcome.business_key),
                result=result,
            )
        return outcome

    def dedup_lookup(self, request: Request) -> Dict[str, Any]:
        with self._state_lock:
            record = self.store.get(request.business_key)
            if record is None:
                return {"status": "missing", "business_key": request.business_key}
            if record.payload_digest != request.payload_digest:
                return {
                    "status": "conflict",
                    "business_key": request.business_key,
                    "existing_digest": record.payload_digest,
                    "request_digest": request.payload_digest,
                }
            if record.status == RecordStatus.SUCCEEDED:
                return {
                    "status": "hit",
                    "business_key": request.business_key,
                    "result": copy.deepcopy(record.result),
                }
            return {"status": record.status.value, "business_key": request.business_key}

    def recover_active(
        self,
        now_ms: float,
        side_effect: Optional[SideEffect] = None,
        only_expired: bool = False,
    ) -> RecoveryReport:
        wall_started = time.perf_counter()
        report = RecoveryReport(started_at_ms=now_ms, finished_at_ms=now_ms, wall_ms=0.0)

        with self._state_lock:
            for record in self.store.values():
                if record.is_terminal:
                    continue
                if only_expired and record.lease_active(now_ms):
                    continue

                receipt = self.effects.get(record.effect_id)
                if receipt is not None:
                    result = receipt.get("result", receipt)
                    age_ms = max(0.0, now_ms - record.updated_at_ms)
                    self.complete(
                        record.business_key,
                        result,
                        now_ms,
                        fencing_token=record.fencing_token,
                    )
                    report.recovered.append(
                        {
                            "business_key": record.business_key,
                            "effect_id": record.effect_id,
                            "previous_status": record.status.value,
                            "owner_id": record.owner_id,
                            "fencing_token": record.fencing_token,
                            "restored_result": copy.deepcopy(result),
                            "age_ms": age_ms,
                        }
                    )
                    self.metrics.recovered += 1
                    continue

                new_token = self.store.next_fencing_token()
                record.status = RecordStatus.RUNNING
                record.owner_id = self.owner_id
                record.fencing_token = new_token
                record.attempt += 1
                record.updated_at_ms = now_ms
                record.heartbeat_at_ms = now_ms
                record.lease_expires_at_ms = now_ms + self.lease_ttl_ms
                record.version += 1
                self.store.put(record)
                self.locks.acquire(
                    record.business_key,
                    self.owner_id,
                    new_token,
                    now_ms,
                    self.lease_ttl_ms,
                )

                if side_effect is None:
                    report.pending.append(record.business_key)
                    continue

                try:
                    executed = self.effects.execute(
                        record.effect_id,
                        lambda: side_effect(record.business_key, record.payload_digest),
                        now_ms=now_ms,
                    )
                    self.complete_effect(
                        record.business_key,
                        executed,
                        now_ms,
                        fencing_token=new_token,
                    )
                    report.retried.append(record.business_key)
                    self.metrics.retried_after_miss += 1
                except Exception as exc:  # noqa: BLE001 - recovery records and continues
                    self.fail(
                        record.business_key,
                        {"type": type(exc).__name__, "message": str(exc)},
                        now_ms,
                        fencing_token=new_token,
                    )
                    report.failures.append(
                        {"business_key": record.business_key, "error": str(exc)}
                    )

            self.locks.expire(now_ms)
            self.waiters.expire(now_ms)
            report.finished_at_ms = now_ms
            report.wall_ms = (time.perf_counter() - wall_started) * 1000.0
            self.observe_memory()
            return report

    def cleanup(
        self,
        now_ms: float,
        retention_ms: Optional[float] = None,
    ) -> CleanupReport:
        retention = self.retention_ms if retention_ms is None else retention_ms
        report = CleanupReport(now_ms=now_ms, retention_ms=retention)

        with self._state_lock:
            for record in self.store.values():
                if not record.is_terminal or record.terminal_at_ms is None:
                    report.protected.append(
                        {
                            "business_key": record.business_key,
                            "reason": "non_terminal_execution",
                            "status": record.status.value,
                            "created_at_ms": record.created_at_ms,
                            "heartbeat_at_ms": record.heartbeat_at_ms,
                            "lease_expires_at_ms": record.lease_expires_at_ms,
                            "lease_active": record.lease_active(now_ms),
                        }
                    )
                    continue

                age_ms = now_ms - record.terminal_at_ms
                if age_ms < retention:
                    report.retained.append(record.business_key)
                    continue

                self.store.delete(record.business_key)
                self.locks.release(
                    record.business_key, record.owner_id, record.fencing_token
                )
                self.waiters.remove_for_key(record.business_key)
                report.deleted.append(
                    {
                        "business_key": record.business_key,
                        "status": record.status.value,
                        "terminal_at_ms": record.terminal_at_ms,
                        "age_ms": age_ms,
                    }
                )
                self.metrics.cleanup_deleted += 1

            self.locks.expire(now_ms)
            self.waiters.expire(now_ms)
            self.observe_memory()
            return report
