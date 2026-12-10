"""Faulty key-only window used to reproduce the incident symptoms."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class LegacyWindow:
    """A deliberately unsafe regional dedup window.

    It indexes only the business key, keeps state in process memory, has no
    stable downstream effect token, and cleanup ignores execution status.
    """

    window_ms: float = 30_000.0
    records: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    side_effect_calls: List[str] = field(default_factory=list)
    misclassified_payloads: List[Dict[str, Any]] = field(default_factory=list)
    deleted_active_records: List[str] = field(default_factory=list)
    restart_count: int = 0

    def request(
        self,
        business_key: str,
        payload: Any,
        now_ms: float,
        region_id: str = "legacy-region",
    ) -> Dict[str, Any]:
        existing = self.records.get(business_key)
        if existing is not None:
            self.misclassified_payloads.append(
                {
                    "business_key": business_key,
                    "seen_payload": payload,
                    "stored_payload": existing.get("payload"),
                    "region_id": region_id,
                }
            )
            return {
                "decision": "wrong_retry_reuse",
                "business_key": business_key,
                "result": existing["result"],
                "effect_token": existing["effect_token"],
                "region_id": region_id,
            }

        effect_token = f"legacy-raw-effect-{business_key}-{len(self.side_effect_calls) + 1}"
        self.side_effect_calls.append(effect_token)
        result = {"receipt_id": f"legacy-receipt-{len(self.side_effect_calls)}"}
        self.records[business_key] = {
            "business_key": business_key,
            "payload": payload,
            "status": "succeeded",
            "result": result,
            "effect_token": effect_token,
            "created_at_ms": now_ms,
            "region_id": region_id,
        }
        return {
            "decision": "executed",
            "business_key": business_key,
            "result": result,
            "effect_token": effect_token,
            "region_id": region_id,
        }

    def add_active_record(self, business_key: str, now_ms: float) -> None:
        self.records[business_key] = {
            "business_key": business_key,
            "payload": {"long_running": True},
            "status": "running",
            "result": None,
            "effect_token": f"legacy-running-{business_key}",
            "created_at_ms": now_ms,
            "region_id": "legacy-region",
        }

    def restart(self) -> None:
        """Simulate rolling restart losing non-replicated regional memory."""
        self.records.clear()
        self.restart_count += 1

    def cleanup(self, now_ms: float) -> List[str]:
        deleted: List[str] = []
        for business_key, record in list(self.records.items()):
            if now_ms - record["created_at_ms"] < self.window_ms:
                continue
            if record.get("status") == "running":
                self.deleted_active_records.append(business_key)
            del self.records[business_key]
            deleted.append(business_key)
        return deleted
