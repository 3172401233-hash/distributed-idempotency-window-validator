"""Core domain objects for the idempotency window state machine."""

from __future__ import annotations

import dataclasses
import enum
import json
from typing import Any, Dict, Optional

from .fingerprint import (
    canonical_payload_bytes,
    payload_digest,
    stable_effect_id,
    validate_business_key,
)


class RecordStatus(str, enum.Enum):
    CLAIMED = "claimed"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Decision(str, enum.Enum):
    CREATED = "created"
    COMPLETED = "completed"
    REPLAY_RESULT = "replay_result"
    IN_FLIGHT = "in_flight"
    RECOVERED = "recovered"
    PAYLOAD_CONFLICT = "payload_conflict"
    FAILED = "failed"


@dataclasses.dataclass(frozen=True)
class Request:
    """A request identity. The payload is fingerprinted but not retained."""

    business_key: str
    payload: Any = None
    request_id: Optional[str] = None
    waiter_id: Optional[str] = None
    payload_digest: str = dataclasses.field(init=False)
    effect_id: str = dataclasses.field(init=False)
    canonical_size: int = dataclasses.field(init=False)

    def __post_init__(self) -> None:
        validate_business_key(self.business_key)
        canonical = canonical_payload_bytes(self.payload)
        digest = payload_digest(self.payload)
        object.__setattr__(self, "payload_digest", digest)
        object.__setattr__(self, "effect_id", stable_effect_id(self.business_key, digest))
        object.__setattr__(self, "canonical_size", len(canonical))


@dataclasses.dataclass
class IdempotencyRecord:
    business_key: str
    payload_digest: str
    effect_id: str
    status: RecordStatus = RecordStatus.CLAIMED
    owner_id: str = "unknown"
    fencing_token: int = 1
    attempt: int = 1
    created_at_ms: float = 0.0
    updated_at_ms: float = 0.0
    lease_expires_at_ms: float = 0.0
    heartbeat_at_ms: float = 0.0
    terminal_at_ms: Optional[float] = None
    retention_until_ms: Optional[float] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[Dict[str, Any]] = None
    version: int = 1
    region_id: Optional[str] = None

    @property
    def is_terminal(self) -> bool:
        return self.status in (RecordStatus.SUCCEEDED, RecordStatus.FAILED)

    @property
    def is_active(self) -> bool:
        return not self.is_terminal

    def lease_active(self, now_ms: float) -> bool:
        return now_ms < self.lease_expires_at_ms

    def estimated_bytes(self) -> int:
        result_bytes = len(
            json.dumps(self.result or {}, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
        )
        error_bytes = len(
            json.dumps(self.error or {}, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
        )
        return (
            256
            + len(self.business_key.encode("utf-8"))
            + len(self.payload_digest)
            + len(self.effect_id)
            + len(self.owner_id.encode("utf-8"))
            + result_bytes
            + error_bytes
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "business_key": self.business_key,
            "payload_digest": self.payload_digest,
            "effect_id": self.effect_id,
            "status": self.status.value,
            "owner_id": self.owner_id,
            "fencing_token": self.fencing_token,
            "attempt": self.attempt,
            "created_at_ms": self.created_at_ms,
            "updated_at_ms": self.updated_at_ms,
            "lease_expires_at_ms": self.lease_expires_at_ms,
            "heartbeat_at_ms": self.heartbeat_at_ms,
            "terminal_at_ms": self.terminal_at_ms,
            "retention_until_ms": self.retention_until_ms,
            "result": self.result,
            "error": self.error,
            "version": self.version,
            "region_id": self.region_id,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "IdempotencyRecord":
        values = dict(data)
        values["status"] = RecordStatus(values["status"])
        return cls(**values)


@dataclasses.dataclass
class WaitTicket:
    ticket_id: str
    business_key: str
    waiter_id: str
    created_at_ms: float
    expires_at_ms: float
    notified: bool = False

    def estimated_bytes(self) -> int:
        return (
            192
            + len(self.ticket_id.encode("utf-8"))
            + len(self.business_key.encode("utf-8"))
            + len(self.waiter_id.encode("utf-8"))
        )


@dataclasses.dataclass
class LockEntry:
    business_key: str
    owner_id: str
    fencing_token: int
    acquired_at_ms: float
    expires_at_ms: float

    def estimated_bytes(self) -> int:
        return (
            160
            + len(self.business_key.encode("utf-8"))
            + len(self.owner_id.encode("utf-8"))
        )


@dataclasses.dataclass
class RequestOutcome:
    decision: Decision
    business_key: str
    payload_digest: str
    effect_id: str
    record: Optional[IdempotencyRecord] = None
    result: Optional[Dict[str, Any]] = None
    ticket: Optional[WaitTicket] = None
    conflict_digest: Optional[str] = None
    reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "decision": self.decision.value,
            "business_key": self.business_key,
            "payload_digest": self.payload_digest,
            "effect_id": self.effect_id,
            "record": self.record.to_dict() if self.record is not None else None,
            "result": self.result,
            "ticket": dataclasses.asdict(self.ticket) if self.ticket is not None else None,
            "conflict_digest": self.conflict_digest,
            "reason": self.reason,
        }


@dataclasses.dataclass
class RecoveryReport:
    started_at_ms: float
    finished_at_ms: float
    wall_ms: float
    recovered: list = dataclasses.field(default_factory=list)
    retried: list = dataclasses.field(default_factory=list)
    pending: list = dataclasses.field(default_factory=list)
    failures: list = dataclasses.field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class CleanupReport:
    now_ms: float
    retention_ms: float
    deleted: list = dataclasses.field(default_factory=list)
    protected: list = dataclasses.field(default_factory=list)
    retained: list = dataclasses.field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)
