"""Record and external-effect stores, including an append-only JSONL journal."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from .budgets import BudgetExceeded
from .models import IdempotencyRecord


class InMemoryRecordStore:
    def __init__(self, max_records: int = 4096):
        self.max_records = max_records
        self._records: Dict[str, IdempotencyRecord] = {}
        self._record_bytes: Dict[str, int] = {}
        self._estimated_bytes = 0
        self.fence_seq = 0
        self._lock = threading.RLock()

    def get(self, business_key: str) -> Optional[IdempotencyRecord]:
        with self._lock:
            return self._records.get(business_key)

    def put(self, record: IdempotencyRecord) -> None:
        with self._lock:
            key = record.business_key
            previous = self._records.get(key)
            if previous is None and len(self._records) >= self.max_records:
                raise BudgetExceeded("records", self.max_records, len(self._records))
            previous_bytes = self._record_bytes.get(
                key, previous.estimated_bytes() if previous is not None else 0
            )
            next_bytes = record.estimated_bytes()
            self._estimated_bytes += next_bytes - previous_bytes
            self._records[key] = record
            self._record_bytes[key] = next_bytes
            self.fence_seq = max(self.fence_seq, record.fencing_token)

    def delete(self, business_key: str) -> bool:
        with self._lock:
            record = self._records.pop(business_key, None)
            if record is None:
                return False
            self._estimated_bytes -= self._record_bytes.pop(
                business_key, record.estimated_bytes()
            )
            return True

    def values(self) -> List[IdempotencyRecord]:
        with self._lock:
            return list(self._records.values())

    def keys(self) -> List[str]:
        with self._lock:
            return list(self._records.keys())

    def __len__(self) -> int:
        with self._lock:
            return len(self._records)

    def estimated_bytes(self) -> int:
        with self._lock:
            return self._estimated_bytes

    def next_fencing_token(self) -> int:
        with self._lock:
            self.fence_seq += 1
            return self.fence_seq


class JournaledRecordStore(InMemoryRecordStore):
    """Append-only record journal that can be replayed after a process crash."""

    def __init__(self, path: str | os.PathLike[str], max_records: int = 4096, fsync: bool = True):
        super().__init__(max_records=max_records)
        self.path = Path(path)
        self.fsync = fsync
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            self._replay()

    def _append(self, event: Dict[str, Any]) -> None:
        line = json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n"
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())

    def _replay(self) -> None:
        with self.path.open("r", encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, start=1):
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise RuntimeError(
                        f"corrupt idempotency journal {self.path}:{line_number}"
                    ) from exc
                event_type = event.get("type")
                if event_type == "upsert":
                    record = IdempotencyRecord.from_dict(event["record"])
                    record_bytes = record.estimated_bytes()
                    previous_bytes = self._record_bytes.get(record.business_key)
                    if previous_bytes is not None:
                        self._estimated_bytes -= previous_bytes
                    self._records[record.business_key] = record
                    self._record_bytes[record.business_key] = record_bytes
                    self._estimated_bytes += record_bytes
                    self.fence_seq = max(self.fence_seq, record.fencing_token)
                elif event_type == "delete":
                    key = event["business_key"]
                    self._records.pop(key, None)
                    self._estimated_bytes -= self._record_bytes.pop(key, 0)
                else:
                    raise RuntimeError(
                        f"unknown journal event {event_type!r} at {self.path}:{line_number}"
                    )

    def put(self, record: IdempotencyRecord) -> None:
        with self._lock:
            self._append({"type": "upsert", "record": record.to_dict()})
            super().put(record)

    def delete(self, business_key: str) -> bool:
        with self._lock:
            self._append({"type": "delete", "business_key": business_key})
            return super().delete(business_key)


class DurableEffectRegistry:
    """Simulates the cross-region idempotent external-effect endpoint.

    The stable ``effect_id`` is the downstream idempotency token. A repeated
    coordinator attempt returns the persisted receipt and never invokes the
    irreversible operation a second time.
    """

    def __init__(self, path: Optional[str | os.PathLike[str]] = None, fsync: bool = True):
        self.path = Path(path) if path is not None else None
        self.fsync = fsync
        self._effects: Dict[str, Dict[str, Any]] = {}
        self.invocation_count = 0
        self._lock = threading.RLock()
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                self._replay()

    def _append(self, receipt: Dict[str, Any]) -> None:
        assert self.path is not None
        line = json.dumps(
            {"type": "effect_applied", "receipt": receipt},
            ensure_ascii=False,
            separators=(",", ":"),
        ) + "\n"
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())

    def _replay(self) -> None:
        assert self.path is not None
        with self.path.open("r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                event = json.loads(line)
                receipt = event["receipt"]
                self._effects[receipt["effect_id"]] = receipt
        self.invocation_count = len(self._effects)

    def get(self, effect_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            receipt = self._effects.get(effect_id)
            return copy.deepcopy(receipt) if receipt is not None else None

    def execute(
        self,
        effect_id: str,
        operation: Callable[[], Dict[str, Any]],
        now_ms: Optional[float] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            existing = self._effects.get(effect_id)
            if existing is not None:
                return {
                    "receipt": copy.deepcopy(existing),
                    "deduplicated": True,
                    "invoked": False,
                }

            self.invocation_count += 1
            operation_result = operation()
            if not isinstance(operation_result, dict):
                operation_result = {"value": operation_result}
            receipt_id = "rcpt-" + hashlib.sha256(effect_id.encode("utf-8")).hexdigest()[:24]
            receipt = {
                "effect_id": effect_id,
                "receipt_id": receipt_id,
                "applied_at_ms": float(now_ms if now_ms is not None else 0.0),
                "result": copy.deepcopy(operation_result),
            }
            self._effects[effect_id] = receipt
            if self.path is not None:
                self._append(receipt)
            return {
                "receipt": copy.deepcopy(receipt),
                "deduplicated": False,
                "invoked": True,
            }

    def __len__(self) -> int:
        with self._lock:
            return len(self._effects)
