import unittest

from idempotency_window.budgets import MemoryBudget
from idempotency_window.coordinator import IdempotencyCoordinator
from idempotency_window.models import Request
from idempotency_window.store import InMemoryRecordStore


class RecoverySchedulingTests(unittest.TestCase):
    def test_expired_lease_recovery_skips_live_lease(self):
        coordinator = IdempotencyCoordinator(
            store=InMemoryRecordStore(max_records=8),
            budget=MemoryBudget(max_records=8, max_locks=8, max_waiters=4),
            owner_id="scheduler",
            lease_ttl_ms=1_000.0,
        )
        outcome = coordinator.submit(Request("leased-job", {"job": "run"}), now_ms=0.0)
        coordinator.mark_running(
            "leased-job", now_ms=0.0, fencing_token=outcome.record.fencing_token
        )

        live = coordinator.recover_active(now_ms=500.0, only_expired=True)
        self.assertEqual(live.recovered, [])
        self.assertEqual(live.retried, [])
        self.assertIsNotNone(coordinator.store.get("leased-job"))

        calls = []
        expired = coordinator.recover_active(
            now_ms=2_000.0,
            side_effect=lambda key, digest: calls.append(digest) or {"ok": True},
            only_expired=True,
        )
        self.assertEqual(expired.retried, ["leased-job"])
        self.assertEqual(len(calls), 1)
        record = coordinator.store.get("leased-job")
        self.assertEqual(record.status.value, "succeeded")


if __name__ == "__main__":
    unittest.main()
