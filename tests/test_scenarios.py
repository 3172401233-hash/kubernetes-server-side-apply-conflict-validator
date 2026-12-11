import unittest

from ssa_conflict_validator.config import ValidatorConfig
from ssa_conflict_validator.scenarios import (
    run_concurrency_check,
    run_memory_pressure,
    run_naive_incident,
    run_performance_benchmark,
    run_safe_incident,
)


class ScenarioTests(unittest.TestCase):
    def test_canonical_safe_incident_passes_all_checks(self):
        report = run_safe_incident()
        self.assertTrue(report["ok"], [c for c in report["checks"] if not c["passed"]])
        metrics = report["metrics"]
        self.assertEqual(metrics["unforced_conflicts"], 1)
        self.assertGreaterEqual(metrics["stale_rejections_before_delete"], 3)
        self.assertGreaterEqual(metrics["deleted_rejections"], 5)
        self.assertEqual(metrics["forced_transfers"], 1)
        self.assertEqual(metrics["resurrected_fields"], 0)
        self.assertEqual(metrics["stale_rollbacks"], 0)
        self.assertEqual(metrics["duplicate_owners"], 0)
        self.assertEqual(metrics["unowned_fields"], 0)
        self.assertEqual(metrics["unaffected_resources_changed"], 0)

    def test_naive_engine_reproduces_failure_modes(self):
        report = run_naive_incident()
        metrics = report["metrics"]
        self.assertEqual(report["conflict_errors"], 0)
        self.assertGreaterEqual(metrics["alternating_overwrites"], 2)
        self.assertGreaterEqual(metrics["stale_rollbacks"], 1)
        self.assertGreaterEqual(metrics["resurrections"], 2)
        self.assertGreaterEqual(metrics["unowned_after_restart"], 1)

    def test_memory_pressure_enforces_all_caps(self):
        report = run_memory_pressure()
        self.assertTrue(report["ok"], report["checks"])
        for check in report["checks"]:
            self.assertTrue(check["passed"], check)

    def test_concurrency_preserves_owner_value_and_rv(self):
        report = run_concurrency_check()
        self.assertTrue(report["ok"], report.get("audit"))
        self.assertGreater(report["accepted"], 0)
        self.assertGreater(report["conflicts"], 0)
        self.assertEqual(report["owner"], report["last_accepted_manager"])

    def test_performance_benchmark_returns_ratio(self):
        report = run_performance_benchmark(
            ValidatorConfig(benchmark_patches=1000, benchmark_objects=32)
        )
        self.assertGreater(report["safe_patch_rate_per_second"], 0)
        self.assertGreater(report["baseline_rate_per_second"], 0)
        self.assertIn("ratio", report)
        self.assertGreater(report["best_paired_ratio"], 0)


if __name__ == "__main__":
    unittest.main()
