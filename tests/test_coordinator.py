import unittest

from idempotency_window.budgets import BudgetExceeded, MemoryBudget
from idempotency_window.coordinator import FencingError, IdempotencyCoordinator
from idempotency_window.models import Decision, Request
from idempotency_window.store import InMemoryRecordStore


class CoordinatorTests(unittest.TestCase):
    def make_coordinator(self, **budget_kwargs):
        budget = MemoryBudget(**budget_kwargs)
        return IdempotencyCoordinator(
            store=InMemoryRecordStore(max_records=budget.max_records),
            budget=budget,
            owner_id="test-coordinator",
            lease_ttl_ms=1_000.0,
            retention_ms=10_000.0,
        )

    def test_same_key_and_payload_executes_side_effect_once(self):
        coordinator = self.make_coordinator()
        calls = []

        def side_effect(business_key, digest):
            calls.append((business_key, digest))
            return {"receipt_id": f"receipt-{len(calls)}", "amount": 100}

        request = Request("order-1", {"amount": 100})
        first = coordinator.handle(request, now_ms=0.0, side_effect=side_effect)
        self.assertEqual(first.decision, Decision.COMPLETED)
        self.assertEqual(first.result["receipt_id"], "receipt-1")

        retry = coordinator.handle(request, now_ms=10.0, side_effect=side_effect)
        self.assertEqual(retry.decision, Decision.REPLAY_RESULT)
        self.assertEqual(retry.result, first.result)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "order-1")
        self.assertEqual(calls[0][1], request.payload_digest)

    def test_same_key_different_payload_is_conflict(self):
        coordinator = self.make_coordinator()
        calls = []

        def side_effect(business_key, digest):
            calls.append(digest)
            return {"ok": True, "digest": digest}

        original = Request("order-1", {"amount": 100})
        first = coordinator.handle(original, 0.0, side_effect=side_effect)
        self.assertEqual(first.decision, Decision.COMPLETED)

        changed = Request("order-1", {"amount": 200})
        conflict = coordinator.submit(changed, now_ms=10.0)
        self.assertEqual(conflict.decision, Decision.PAYLOAD_CONFLICT)
        self.assertIsNone(conflict.result)
        self.assertEqual(conflict.conflict_digest, original.payload_digest)
        self.assertNotEqual(changed.payload_digest, original.payload_digest)
        self.assertEqual(calls, [original.payload_digest])

        lookup = coordinator.dedup_lookup(changed)
        self.assertEqual(lookup["status"], "conflict")

    def test_in_flight_waiters_are_bounded_and_released_on_completion(self):
        coordinator = self.make_coordinator(max_waiters=2, max_records=8, max_locks=8)
        request = Request("long-job", {"job": "reindex"})
        created = coordinator.submit(request, now_ms=0.0)
        self.assertEqual(created.decision, Decision.CREATED)
        coordinator.mark_running("long-job", now_ms=1.0, fencing_token=created.record.fencing_token)

        first_wait = coordinator.submit(
            Request("long-job", {"job": "reindex"}, waiter_id="waiter-1"),
            now_ms=2.0,
        )
        second_wait = coordinator.submit(
            Request("long-job", {"job": "reindex"}, waiter_id="waiter-2"),
            now_ms=3.0,
        )
        self.assertEqual(first_wait.decision, Decision.IN_FLIGHT)
        self.assertEqual(second_wait.decision, Decision.IN_FLIGHT)
        self.assertEqual(len(coordinator.waiters), 2)

        with self.assertRaises(BudgetExceeded):
            coordinator.submit(
                Request("long-job", {"job": "reindex"}, waiter_id="waiter-3"),
                now_ms=4.0,
            )
        self.assertEqual(coordinator.metrics.budget_rejections, 1)

        coordinator.complete("long-job", {"done": True}, now_ms=5.0,
                             fencing_token=created.record.fencing_token)
        self.assertEqual(len(coordinator.waiters), 0)
        self.assertEqual(coordinator.metrics.waiters_notified, 2)

    def test_lock_count_is_fixed_capacity(self):
        coordinator = self.make_coordinator(max_locks=1, max_records=8)
        first = coordinator.submit(Request("key-1", {"n": 1}), now_ms=0.0)
        self.assertEqual(first.decision, Decision.CREATED)

        with self.assertRaises(BudgetExceeded):
            coordinator.submit(Request("key-2", {"n": 2}), now_ms=1.0)

        coordinator.complete(
            "key-1", {"ok": True}, now_ms=2.0,
            fencing_token=first.record.fencing_token,
        )
        second = coordinator.submit(Request("key-2", {"n": 2}), now_ms=3.0)
        self.assertEqual(second.decision, Decision.CREATED)

    def test_state_byte_budget_rejects_new_record(self):
        coordinator = self.make_coordinator(max_state_bytes=1)
        with self.assertRaises(BudgetExceeded) as context:
            coordinator.submit(Request("tiny-key", {"a": 1}), now_ms=0.0)
        self.assertEqual(context.exception.resource, "state_bytes")
        self.assertEqual(len(coordinator.store), 0)

    def test_payload_size_budget_rejects_large_canonical_payload(self):
        coordinator = self.make_coordinator()
        with self.assertRaises(BudgetExceeded) as context:
            coordinator.submit(Request("large-payload", {"data": "x" * 300_000}), now_ms=0.0)
        self.assertEqual(context.exception.resource, "payload_canonical_bytes")
        self.assertEqual(len(coordinator.store), 0)

    def test_waiter_byte_budget_rejects_oversized_waiter_identity(self):
        coordinator = self.make_coordinator(
            max_waiters=4,
            max_records=8,
            max_locks=8,
            max_state_bytes=50_000,
        )
        outcome = coordinator.submit(Request("waiter-budget", {"job": "x"}), now_ms=0.0)
        coordinator.mark_running(
            "waiter-budget", now_ms=1.0, fencing_token=outcome.record.fencing_token
        )
        oversized_waiter = "w" * 100_000
        with self.assertRaises(BudgetExceeded) as context:
            coordinator.submit(
                Request("waiter-budget", {"job": "x"}, waiter_id=oversized_waiter),
                now_ms=2.0,
            )
        self.assertEqual(context.exception.resource, "state_bytes")
        self.assertEqual(len(coordinator.waiters), 0)

    def test_stale_fencing_token_rejected(self):
        coordinator = self.make_coordinator()
        outcome = coordinator.submit(Request("fenced", {"a": 1}), now_ms=0.0)
        with self.assertRaises(FencingError):
            coordinator.mark_running("fenced", now_ms=1.0, fencing_token=outcome.record.fencing_token + 99)

    def test_heartbeat_extends_lease(self):
        coordinator = self.make_coordinator()
        outcome = coordinator.submit(Request("heartbeat-key", {"a": 1}), now_ms=0.0)
        record = coordinator.heartbeat(
            "heartbeat-key", now_ms=90.0,
            fencing_token=outcome.record.fencing_token, ttl_ms=1_000.0,
        )
        self.assertGreaterEqual(record.lease_expires_at_ms, 1_090.0)
        self.assertTrue(record.lease_active(now_ms=1_000.0))


if __name__ == "__main__":
    unittest.main()
