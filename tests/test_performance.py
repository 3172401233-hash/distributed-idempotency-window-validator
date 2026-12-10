import unittest

from idempotency_window.performance import benchmark_dedup_queries, benchmark_throughput


class PerformanceTests(unittest.TestCase):
    def test_dedup_p99_projected_overhead_within_10_percent(self):
        metrics = benchmark_dedup_queries(iterations=1_000, warmup=50)
        self.assertTrue(metrics["p99_target_met"], metrics)
        self.assertLessEqual(metrics["p99_overhead_fraction"], 0.10)

    def test_throughput_projected_ratio_at_least_85_percent(self):
        metrics = benchmark_throughput(iterations=1_000, warmup=50)
        self.assertTrue(metrics["throughput_target_met"], metrics)
        self.assertGreaterEqual(metrics["throughput_ratio"], 0.85)


if __name__ == "__main__":
    unittest.main()
