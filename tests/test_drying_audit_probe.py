"""Unit tests for drying_audit_probe parity suite and linear-memory baseline."""

from __future__ import annotations

import unittest

from cocoon_dryer_batch.drying_audit_probe import (
    DryingAuditProbeService,
    generate_synthetic_drying_lot,
)


class TestDryingAuditProbe(unittest.TestCase):
    """Verify multi-topology parity reports, fault replay, and linear heap scaling."""

    def setUp(self) -> None:
        self.probe = DryingAuditProbeService()

    def test_six_topology_parity_audit_exact(self) -> None:
        samples = generate_synthetic_drying_lot(count=24, seed=42)
        report = self.probe.run_parity_audit(samples=samples)
        self.assertTrue(report.all_passed)
        self.assertTrue(report.retraction_exact)
        self.assertTrue(report.rollback_isolated)
        self.assertEqual(len(report.cases), 6)
        for case in report.cases:
            self.assertTrue(case.passed, f"Topology failed: {case.topology}")
            self.assertEqual(case.max_abs_diff, 0.0)
            self.assertEqual(case.exact_digest, report.baseline_digest)

    def test_linear_memory_baseline_stays_bounded(self) -> None:
        mem_report = self.probe.measure_linear_memory(sizes=(40, 120, 240))
        self.assertEqual(len(mem_report.samples), 3)
        self.assertTrue(mem_report.linear_ok)
        for sample in mem_report.samples:
            self.assertGreater(sample.peak_kb, 0.0)
            self.assertGreater(sample.bytes_per_item, 0.0)

    def test_fault_replay_confirms_all_four_invariants(self) -> None:
        summary = self.probe.run_fault_replay()
        self.assertTrue(summary.parity.all_passed)
        self.assertTrue(summary.stale_revision_rejected)
        self.assertTrue(summary.late_retraction_exact)
        self.assertTrue(summary.rollback_cleared_stale_accum)
        self.assertTrue(summary.memory_linear_ok)

    def test_synthetic_generator_is_deterministic_by_seed(self) -> None:
        a = generate_synthetic_drying_lot(count=15, seed=77)
        b = generate_synthetic_drying_lot(count=15, seed=77)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 15)

    def test_parity_report_to_dict_serializes_cleanly(self) -> None:
        report = self.probe.run_parity_audit(samples=generate_synthetic_drying_lot(count=9, seed=5))
        data = report.to_dict()
        self.assertIn("baseline_digest", data)
        self.assertEqual(len(data["cases"]), 6)

    def test_single_size_memory_probe_returns_unit_growth(self) -> None:
        mem_report = self.probe.measure_linear_memory(sizes=(64,))
        self.assertEqual(mem_report.growth_ratio, 1.0)
        self.assertTrue(mem_report.linear_ok)


if __name__ == "__main__":
    unittest.main()
