"""Bounded logical lock and waiter registries."""

from __future__ import annotations

import itertools
import threading
from typing import Dict, List, Optional

from .budgets import BudgetExceeded
from .models import LockEntry, WaitTicket


class LockRegistry:
    def __init__(self, max_entries: int):
        self.max_entries = max_entries
        self._locks: Dict[str, LockEntry] = {}
        self._bytes = 0
        self._lock = threading.RLock()
        self._token_sequence = itertools.count(1)

    def acquire(
        self,
        business_key: str,
        owner_id: str,
        fencing_token: int,
        now_ms: float,
        ttl_ms: float,
    ) -> Optional[LockEntry]:
        with self._lock:
            existing = self._locks.get(business_key)
            if (
                existing is not None
                and existing.owner_id != owner_id
                and existing.expires_at_ms > now_ms
            ):
                return None
            if existing is None and len(self._locks) >= self.max_entries:
                raise BudgetExceeded("locks", self.max_entries, len(self._locks))
            if existing is not None:
                self._bytes -= existing.estimated_bytes()
            entry = LockEntry(
                business_key=business_key,
                owner_id=owner_id,
                fencing_token=fencing_token,
                acquired_at_ms=now_ms,
                expires_at_ms=now_ms + ttl_ms,
            )
            self._locks[business_key] = entry
            self._bytes += entry.estimated_bytes()
            return entry

    def release(self, business_key: str, owner_id: str, fencing_token: int) -> bool:
        with self._lock:
            entry = self._locks.get(business_key)
            if (
                entry is None
                or entry.owner_id != owner_id
                or entry.fencing_token != fencing_token
            ):
                return False
            del self._locks[business_key]
            self._bytes -= entry.estimated_bytes()
            return True

    def heartbeat(
        self,
        business_key: str,
        owner_id: str,
        fencing_token: int,
        now_ms: float,
        ttl_ms: float,
    ) -> bool:
        with self._lock:
            entry = self._locks.get(business_key)
            if (
                entry is None
                or entry.owner_id != owner_id
                or entry.fencing_token != fencing_token
            ):
                return False
            self._bytes -= entry.estimated_bytes()
            entry.expires_at_ms = now_ms + ttl_ms
            self._bytes += entry.estimated_bytes()
            return True

    def expire(self, now_ms: float) -> List[str]:
        with self._lock:
            expired = [
                key
                for key, entry in self._locks.items()
                if entry.expires_at_ms <= now_ms
            ]
            for key in expired:
                entry = self._locks.pop(key)
                self._bytes -= entry.estimated_bytes()
            return expired

    def get(self, business_key: str) -> Optional[LockEntry]:
        with self._lock:
            return self._locks.get(business_key)

    def __len__(self) -> int:
        with self._lock:
            return len(self._locks)

    def estimated_bytes(self) -> int:
        with self._lock:
            return self._bytes

    def snapshot(self) -> List[Dict[str, object]]:
        with self._lock:
            return [
                {
                    "business_key": entry.business_key,
                    "owner_id": entry.owner_id,
                    "fencing_token": entry.fencing_token,
                    "expires_at_ms": entry.expires_at_ms,
                }
                for entry in self._locks.values()
            ]


class WaiterRegistry:
    def __init__(self, max_waiters: int):
        self.max_waiters = max_waiters
        self._tickets: Dict[str, WaitTicket] = {}
        self._bytes = 0
        self._lock = threading.RLock()
        self._sequence = itertools.count(1)

    def register(
        self,
        business_key: str,
        waiter_id: str,
        now_ms: float,
        ttl_ms: float,
    ) -> WaitTicket:
        with self._lock:
            if len(self._tickets) >= self.max_waiters:
                raise BudgetExceeded("waiters", self.max_waiters, len(self._tickets))
            ticket_id = f"wait-{next(self._sequence):06d}-{waiter_id}"
            ticket = WaitTicket(
                ticket_id=ticket_id,
                business_key=business_key,
                waiter_id=waiter_id,
                created_at_ms=now_ms,
                expires_at_ms=now_ms + ttl_ms,
            )
            self._tickets[ticket_id] = ticket
            self._bytes += ticket.estimated_bytes()
            return ticket

    def notify_key(self, business_key: str) -> List[WaitTicket]:
        with self._lock:
            tickets = [
                ticket
                for ticket in self._tickets.values()
                if ticket.business_key == business_key and not ticket.notified
            ]
            for ticket in tickets:
                ticket.notified = True
            return tickets

    def remove_for_key(self, business_key: str) -> List[str]:
        with self._lock:
            ticket_ids = [
                ticket_id
                for ticket_id, ticket in self._tickets.items()
                if ticket.business_key == business_key
            ]
            for ticket_id in ticket_ids:
                ticket = self._tickets.pop(ticket_id)
                self._bytes -= ticket.estimated_bytes()
            return ticket_ids

    def remove(self, ticket_id: str) -> bool:
        with self._lock:
            ticket = self._tickets.pop(ticket_id, None)
            if ticket is None:
                return False
            self._bytes -= ticket.estimated_bytes()
            return True

    def expire(self, now_ms: float) -> List[str]:
        with self._lock:
            expired = [
                ticket_id
                for ticket_id, ticket in self._tickets.items()
                if ticket.expires_at_ms <= now_ms
            ]
            for ticket_id in expired:
                ticket = self._tickets.pop(ticket_id)
                self._bytes -= ticket.estimated_bytes()
            return expired

    def __len__(self) -> int:
        with self._lock:
            return len(self._tickets)

    def estimated_bytes(self) -> int:
        with self._lock:
            return self._bytes

    def snapshot(self) -> List[Dict[str, object]]:
        with self._lock:
            return [dataclasses_asdict(ticket) for ticket in self._tickets.values()]


def dataclasses_asdict(ticket: WaitTicket) -> Dict[str, object]:
    return {
        "ticket_id": ticket.ticket_id,
        "business_key": ticket.business_key,
        "waiter_id": ticket.waiter_id,
        "created_at_ms": ticket.created_at_ms,
        "expires_at_ms": ticket.expires_at_ms,
        "notified": ticket.notified,
    }
