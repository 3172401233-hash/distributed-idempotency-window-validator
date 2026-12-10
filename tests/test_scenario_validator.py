import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from idempotency_window.scenario import run_scenario
from idempotency_window.validator import validate_report


class ScenarioValidatorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = run_scenario(include_performance=True, benchmark_iterations=1_000)
        cls.result = validate_report(cls.report)

    def test_deterministic_scenario_passes_all_invariants(self):
        self.assertTrue(self.result.passed, [issue.to_dict() for issue in self.result.issues])
        self.assertEqual(
            self.report["correct_run"]["side_effect_counts"][
                self.report["correct_run"]["same_payload_key"]
            ],
            1,
        )
        self.assertTrue(self.report["correct_run"]["retry_result_match"])
        self.assertTrue(self.report["correct_run"]["payload_conflict"]["observed"])
        self.assertIn(
            self.report["correct_run"]["long_running_key"],
            self.report["correct_run"]["cleanup"]["protected_keys"],
        )

    def test_performance_targets_are_met(self):
        performance = self.report["performance"]
        self.assertGreaterEqual(
            performance["throughput"]["throughput_ratio"], 0.85
        )
        self.assertLessEqual(
            performance["dedup_query"]["p99_overhead_fraction"], 0.10
        )

    def test_validator_detects_duplicate_side_effect(self):
        mutated = json.loads(json.dumps(self.report))
        key = mutated["correct_run"]["same_payload_key"]
        mutated["correct_run"]["side_effect_counts"][key] = 2
        result = validate_report(mutated)
        self.assertFalse(result.passed)
        codes = {issue.code for issue in result.issues}
        self.assertIn("DUPLICATE_SIDE_EFFECT", codes)

    def test_validator_detects_running_record_cleanup(self):
        mutated = json.loads(json.dumps(self.report))
        long_key = mutated["correct_run"]["long_running_key"]
        mutated["correct_run"]["cleanup"]["protected_keys"].remove(long_key)
        mutated["correct_run"]["cleanup"]["deleted_nonterminal"].append(
            {"business_key": long_key, "status": "running"}
        )
        result = validate_report(mutated)
        codes = {issue.code for issue in result.issues}
        self.assertIn("RUNNING_RECORD_DELETED", codes)
        self.assertIn("NON_TERMINAL_CLEANUP", codes)

    def test_cli_writes_and_validates_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "report.json"
            command = [
                sys.executable,
                "-m",
                "idempotency_window.cli",
                "scenario",
                "--output",
                str(output),
                "--iterations",
                "500",
            ]
            completed = subprocess.run(
                command,
                cwd=Path(__file__).resolve().parents[1],
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr + completed.stdout)
            payload = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(payload["validation"]["passed"])


if __name__ == "__main__":
    unittest.main()
