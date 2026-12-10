"""Unit tests for airflow_step_acc micro-batch accumulation, clipping, and fencing."""

from __future__ import annotations

import unittest

from cocoon_dryer_batch.airflow_step_acc import (
    AirflowStepAccService,
    StepAccConfig,
    compute_decayed_lr,
    compute_l2_norm,
    initial_weight_state,
)
from cocoon_dryer_batch.moisture_curve_norm import MoistureCurveNormService
from cocoon_dryer_batch.oven_zone_reduce import OvenZoneReduceService
from cocoon_dryer_batch.tray_lot_ingest import TraySample


def _make_norm_batch(temps: list[float]):
    raw = [
        TraySample(
            lot_id=f"A-{i}",
            tier_id=(i % 2) + 1,
            tray_index=i,
            stage_ts=1000 + i * 20,
            wet_bulb_c=temp,
            mass_loss_g=18.5 + i * 0.2,
            airflow_mps=1.7 + i * 0.02,
            weight_kg=4.0 + (i % 3) * 0.5,
        )
        for i, temp in enumerate(temps)
    ]
    normed, _ = MoistureCurveNormService().normalize_batch(raw)
    return normed


class TestAirflowStepAcc(unittest.TestCase):
    """Verify exact micro-batch weight parity, norm clipping, decay, and fencing."""

    def setUp(self) -> None:
        self.reduce = OvenZoneReduceService()
        self.acc = AirflowStepAccService()
        self.cfg = StepAccConfig(base_lr=0.05, decay_rate=0.2, max_grad_norm=2.0)

    def test_micro_batch_matches_full_batch_and_rejects_stale_revision(self) -> None:
        normed = _make_norm_batch([61.0, 62.5, 63.2, 61.8, 62.9, 63.7])
        full_red = self.reduce.reduce_tree([normed])
        micro_reds = [
            self.reduce.reduce_tree([normed[i : i + 2]])
            for i in range(0, len(normed), 2)
        ]

        r_full = self.acc.apply_micro_batches(
            initial_weight_state(), [full_red], expected_revision=0, config=self.cfg
        )
        r_micro = self.acc.apply_micro_batches(
            initial_weight_state(), micro_reds, expected_revision=0, config=self.cfg
        )
        self.assertTrue(r_full.accepted)
        self.assertTrue(r_micro.accepted)
        self.assertEqual(r_full.state.weights, r_micro.state.weights)
        self.assertEqual(r_micro.revision, 1)

        stale = self.acc.accumulate_micro_reduction(
            state=r_micro.state,
            reduction=full_red,
            expected_revision=0,
            config=self.cfg,
        )
        self.assertFalse(stale.accepted)
        self.assertEqual(stale.reason, "stale_revision")
        self.assertEqual(stale.state.weights, r_micro.state.weights)

    def test_l2_gradient_clipping_triggers_on_large_residual(self) -> None:
        normed = _make_norm_batch([88.0, 90.0, 89.0])
        red = self.reduce.reduce_tree([normed])
        rec = self.acc.apply_micro_batches(
            initial_weight_state(), [red], expected_revision=0, config=self.cfg
        )
        self.assertTrue(rec.accepted)
        self.assertTrue(rec.was_clipped)
        self.assertGreater(rec.raw_grad_norm, self.cfg.max_grad_norm)
        self.assertAlmostEqual(rec.clipped_grad_norm, self.cfg.max_grad_norm, places=9)

    def test_stage_wise_learning_rate_decays_monotonically(self) -> None:
        lr0 = compute_decayed_lr(0, base_lr=0.1, decay_rate=0.25)
        lr1 = compute_decayed_lr(1, base_lr=0.1, decay_rate=0.25)
        lr4 = compute_decayed_lr(4, base_lr=0.1, decay_rate=0.25)
        self.assertAlmostEqual(lr0, 0.1)
        self.assertGreater(lr0, lr1)
        self.assertGreater(lr1, lr4)
        self.assertAlmostEqual(lr4, 0.05)

    def test_flush_empty_accumulator_is_rejected(self) -> None:
        rec = self.acc.flush_step(initial_weight_state(), expected_revision=0, config=self.cfg)
        self.assertFalse(rec.accepted)
        self.assertEqual(rec.reason, "empty_accumulator")

    def test_isolate_on_rollback_clears_pending_accumulators(self) -> None:
        normed = _make_norm_batch([63.0, 64.0])
        red = self.reduce.reduce_tree([normed])
        dirty = self.acc.accumulate_micro_reduction(
            initial_weight_state(revision=2, step_count=2),
            reduction=red,
            expected_revision=2,
            config=self.cfg,
        ).state
        self.assertTrue(dirty.has_pending_accum())
        clean = self.acc.isolate_on_rollback(1, 1, (0.95, 0.98, 1.01))
        self.assertFalse(clean.has_pending_accum())
        self.assertEqual(clean.revision, 1)
        self.assertEqual(clean.weights, (0.95, 0.98, 1.01))

    def test_overflow_safe_l2_norm_on_huge_values(self) -> None:
        norm = compute_l2_norm([3e154, 4e154, 0.0])
        self.assertAlmostEqual(norm, 5e154, delta=1e140)

    def test_empty_reduction_accumulates_as_noop(self) -> None:
        empty_red = self.reduce.reduce_tree([])
        st = initial_weight_state()
        rec = self.acc.accumulate_micro_reduction(st, empty_red, expected_revision=0, config=self.cfg)
        self.assertTrue(rec.accepted)
        self.assertEqual(rec.reason, "empty_micro_batch_noop")
        self.assertFalse(rec.state.has_pending_accum())


if __name__ == "__main__":
    unittest.main()
