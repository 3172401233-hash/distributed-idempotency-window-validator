import unittest

from idempotency_window.budgets import MemoryBudget
from idempotency_window.coordinator import IdempotencyCoordinator
from idempotency_window.models import Request
from idempotency_window.store import InMemoryRecordStore


class CleanupTests(unittest.TestCase):
    def make_coordinator(self):
        budget = MemoryBudget(max_records=16, max_locks=16, max_waiters=8)
        return IdempotencyCoordinator(
            store=InMemoryRecordStore(max_records=16),
            budget=budget,
            owner_id="cleanup-test",
            lease_ttl_ms=1_000.0,
            retention_ms=100.0,
        )

    def test_cleanup_protects_non_terminal_record_even_when_old(self):
        coordinator = self.make_coordinator()
        outcome = coordinator.submit(Request("running-old", {"job": "long"}), now_ms=0.0)
        coordinator.mark_running(
            "running-old", now_ms=0.0, fencing_token=outcome.record.fencing_token
        )

        report = coordinator.cleanup(now_ms=10_000.0, retention_ms=100.0)
        self.assertEqual(report.deleted, [])
        self.assertEqual(report.protected[0]["business_key"], "running-old")
        self.assertEqual(report.protected[0]["status"], "running")
        self.assertIsNotNone(coordinator.store.get("running-old"))

    def test_cleanup_deletes_terminal_records_only_after_retention(self):
        coordinator = self.make_coordinator()
        done = coordinator.handle(
            Request("done-key", {"n": 1}),
            now_ms=0.0,
            side_effect=lambda key, digest: {"ok": True},
        )
        self.assertEqual(done.decision.value, "completed")

        active = coordinator.submit(Request("active-key", {"n": 2}), now_ms=1.0)
        coordinator.mark_running(
            "active-key", now_ms=2.0, fencing_token=active.record.fencing_token
        )

        first = coordinator.cleanup(now_ms=500.0, retention_ms=100.0)
        self.assertEqual([item["business_key"] for item in first.deleted], ["done-key"])
        self.assertIn(
            "active-key",
            [item["business_key"] for item in first.protected],
        )
        self.assertIsNotNone(coordinator.store.get("active-key"))

        coordinator.complete(
            "active-key", {"ok": True}, now_ms=501.0,
            fencing_token=active.record.fencing_token,
        )
        second = coordinator.cleanup(now_ms=1_000.0, retention_ms=100.0)
        self.assertEqual([item["business_key"] for item in second.deleted], ["active-key"])
        self.assertEqual(coordinator.store.keys(), [])

    def test_memory_snapshot_reports_fixed_caps(self):
        coordinator = self.make_coordinator()
        coordinator.submit(Request("cap-key", {"a": 1}), now_ms=0.0)
        snapshot = coordinator.memory_snapshot()
        self.assertTrue(snapshot.within(coordinator.budget))
        self.assertLessEqual(snapshot.records, coordinator.budget.max_records)
        self.assertLessEqual(snapshot.locks, coordinator.budget.max_locks)
        self.assertLessEqual(snapshot.waiters, coordinator.budget.max_waiters)


if __name__ == "__main__":
    unittest.main()
