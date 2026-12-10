import tempfile
import unittest
from pathlib import Path

from idempotency_window.budgets import MemoryBudget
from idempotency_window.coordinator import IdempotencyCoordinator
from idempotency_window.models import Decision, Request
from idempotency_window.store import DurableEffectRegistry, JournaledRecordStore


class PersistenceRecoveryTests(unittest.TestCase):
    def make_coordinator(self, directory: Path, owner: str = "coord"):
        records_path = directory / "records.jsonl"
        effects_path = directory / "effects.jsonl"
        store = JournaledRecordStore(records_path, max_records=64)
        effects = DurableEffectRegistry(effects_path)
        coordinator = IdempotencyCoordinator(
            store=store,
            effects=effects,
            budget=MemoryBudget(max_records=64, max_locks=64, max_waiters=16),
            owner_id=owner,
            lease_ttl_ms=1_000.0,
            retention_ms=60_000.0,
        )
        return coordinator, records_path, effects_path

    def test_completed_result_survives_restart(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            coordinator, _, _ = self.make_coordinator(directory, "old")
            request = Request("persisted-complete", {"order": 1})
            outcome = coordinator.submit(request, now_ms=0.0)
            executed = coordinator.invoke_effect(
                outcome, 10.0, lambda key, digest: {"receipt_id": "receipt-1"}
            )
            coordinator.complete_effect(
                "persisted-complete", executed, 20.0,
                fencing_token=outcome.record.fencing_token,
            )

            restarted, _, _ = self.make_coordinator(directory, "new")
            replay = restarted.submit(request, now_ms=30.0)
            self.assertEqual(replay.decision, Decision.REPLAY_RESULT)
            self.assertEqual(replay.result, {"receipt_id": "receipt-1"})

    def test_journal_replay_accounts_final_records_once(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            coordinator, records_path, _ = self.make_coordinator(directory, "old")
            request = Request("journal-accounting", {"n": 1})
            outcome = coordinator.submit(request, now_ms=0.0)
            coordinator.mark_running(
                "journal-accounting",
                now_ms=1.0,
                fencing_token=outcome.record.fencing_token,
            )
            coordinator.heartbeat(
                "journal-accounting",
                now_ms=2.0,
                fencing_token=outcome.record.fencing_token,
                ttl_ms=1_000.0,
            )
            coordinator.complete(
                "journal-accounting",
                {"receipt_id": "rcpt-accounting", "ok": True},
                now_ms=3.0,
                fencing_token=outcome.record.fencing_token,
            )

            original_bytes = coordinator.store.estimated_bytes()
            replayed = JournaledRecordStore(records_path, max_records=64)
            self.assertEqual(len(replayed), 1)
            self.assertEqual(replayed.estimated_bytes(), original_bytes)
            self.assertEqual(
                replayed.get("journal-accounting").estimated_bytes(),
                original_bytes,
            )

    def test_crash_after_effect_recovers_receipt_without_second_call(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            calls = []

            def side_effect(business_key, digest):
                calls.append((business_key, digest))
                return {"receipt_id": "external-receipt", "applied": True}

            old, _, _ = self.make_coordinator(directory, "region-a")
            request = Request("crash-after-effect", {"amount": 5})
            outcome = old.submit(request, now_ms=0.0)
            old.mark_running(
                "crash-after-effect", 10.0,
                fencing_token=outcome.record.fencing_token,
            )
            old.invoke_effect(outcome, 20.0, side_effect)
            self.assertEqual(len(calls), 1)

            new, _, _ = self.make_coordinator(directory, "region-b")
            report = new.recover_active(now_ms=120.0, side_effect=side_effect)
            self.assertEqual(len(report.recovered), 1)
            self.assertEqual(report.recovered[0]["business_key"], "crash-after-effect")
            self.assertEqual(report.recovered[0]["restored_result"],
                             {"receipt_id": "external-receipt", "applied": True})
            self.assertEqual(len(calls), 1)

            retry = new.submit(request, now_ms=200.0)
            self.assertEqual(retry.decision, Decision.REPLAY_RESULT)
            self.assertEqual(len(calls), 1)

    def test_recovery_without_effect_receipt_retries_stable_token_once(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            calls = []

            def side_effect(business_key, digest):
                calls.append(digest)
                return {"receipt_id": "recovered-receipt"}

            old, _, _ = self.make_coordinator(directory, "old")
            outcome = old.submit(Request("missing-receipt", {"x": 1}), now_ms=0.0)
            old.mark_running(
                "missing-receipt", 10.0,
                fencing_token=outcome.record.fencing_token,
            )

            new, _, _ = self.make_coordinator(directory, "new")
            report = new.recover_active(now_ms=100.0, side_effect=side_effect)
            self.assertEqual(report.retried, ["missing-receipt"])
            self.assertEqual(len(calls), 1)

            second_restart, _, _ = self.make_coordinator(directory, "third")
            second_report = second_restart.recover_active(now_ms=200.0, side_effect=side_effect)
            self.assertEqual(second_report.recovered, [])
            self.assertEqual(second_report.retried, [])
            self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
