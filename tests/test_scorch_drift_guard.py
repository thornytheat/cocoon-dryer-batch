"""Unit tests for scorch_drift_guard hotspot attenuation, quarantine, and profile checks."""

from __future__ import annotations

import math
import unittest

from cocoon_dryer_batch.moisture_curve_norm import NormalizedTraySample
from cocoon_dryer_batch.scorch_drift_guard import (
    ScorchDriftGuardService,
    ScorchGuardPolicy,
    normalize_extreme_scores,
)
from cocoon_dryer_batch.tray_lot_ingest import TraySample


def _norm_sample(
    lot_id: str,
    wet_bulb_c: float = 62.0,
    z_wb: float = 0.2,
    z_ml: float = 0.1,
    z_af: float = 0.1,
    weight_kg: float = 4.0,
    profile_rev: int = 1,
) -> NormalizedTraySample:
    src = TraySample(
        lot_id=lot_id,
        tier_id=1,
        tray_index=1,
        stage_ts=1200,
        wet_bulb_c=wet_bulb_c,
        mass_loss_g=18.0,
        airflow_mps=1.8,
        weight_kg=weight_kg,
        profile_rev=profile_rev,
    )
    return NormalizedTraySample(
        source=src,
        z_wet_bulb=z_wb,
        z_mass_loss=z_ml,
        z_airflow=z_af,
        confidence_weight=0.5,
        thermal_margin_c=65.0 - wet_bulb_c,
    )


class TestScorchDriftGuard(unittest.TestCase):
    """Verify outlier attenuation, quarantine gating, stale profile rejection, and score safety."""

    def setUp(self) -> None:
        self.svc = ScorchDriftGuardService()
        self.policy = ScorchGuardPolicy(
            expected_profile_rev=2,
            max_safe_wet_bulb_c=95.0,
            z_attenuation_start=2.5,
            z_quarantine_cutoff=5.0,
            max_quarantine_ratio=0.5,
        )

    def test_extreme_score_normalization_overflow_underflow_safe(self) -> None:
        extreme = [1e6, -1e6, 0.0, 999999.0]
        probs = normalize_extreme_scores(extreme, score_scale=6.0)
        self.assertEqual(len(probs), 4)
        self.assertTrue(all(math.isfinite(p) and 0.0 <= p <= 1.0 for p in probs))
        self.assertAlmostEqual(sum(probs), 1.0, places=12)
        self.assertGreater(probs[0], probs[2])
        self.assertGreater(probs[0], probs[1])

    def test_scorched_tray_is_quarantined_while_nominal_trays_pass(self) -> None:
        batch = [
            _norm_sample("OK-1", wet_bulb_c=62.0, z_wb=0.3, profile_rev=2),
            _norm_sample("OK-2", wet_bulb_c=63.0, z_wb=0.5, profile_rev=2),
            _norm_sample("SCORCH-1", wet_bulb_c=104.5, z_wb=1.2, profile_rev=2),
        ]
        rep = self.svc.evaluate_batch("b-scorch", batch, policy=self.policy)
        self.assertFalse(rep.batch_halted)
        self.assertEqual(len(rep.accepted_samples), 2)
        self.assertEqual(rep.quarantined_count, 1)
        actions = {d.lot_id: d.action for d in rep.decisions}
        self.assertEqual(actions["SCORCH-1"], "quarantine")
        self.assertEqual(actions["OK-1"], "pass")

    def test_moderate_outlier_is_attenuated_not_dropped(self) -> None:
        batch = [
            _norm_sample("OK-1", wet_bulb_c=62.0, z_wb=0.4, weight_kg=4.0, profile_rev=2),
            _norm_sample("DRIFT-1", wet_bulb_c=72.0, z_wb=4.0, weight_kg=4.0, profile_rev=2),
        ]
        rep = self.svc.evaluate_batch("b-atten", batch, policy=self.policy)
        self.assertEqual(rep.attenuated_count, 1)
        self.assertEqual(rep.quarantined_count, 0)
        attenuated = [s for s in rep.accepted_samples if s.source.lot_id == "DRIFT-1"][0]
        self.assertLess(attenuated.source.weight_kg, 4.0)
        self.assertLess(attenuated.confidence_weight, 0.5)

    def test_stale_drying_profile_revision_rejected(self) -> None:
        batch = [
            _norm_sample("FRESH-1", profile_rev=2),
            _norm_sample("FRESH-2", profile_rev=2),
            _norm_sample("STALE-OLD", profile_rev=1),
        ]
        rep = self.svc.evaluate_batch("b-stale", batch, policy=self.policy)
        self.assertEqual(rep.stale_profile_count, 1)
        self.assertEqual(rep.quarantined_count, 1)
        stale_dec = [d for d in rep.decisions if d.lot_id == "STALE-OLD"][0]
        self.assertEqual(stale_dec.action, "reject_stale_profile")

    def test_high_quarantine_ratio_halts_poisoned_batch(self) -> None:
        batch = [
            _norm_sample("OK-1", profile_rev=2),
            _norm_sample("BAD-1", wet_bulb_c=110.0, profile_rev=2),
            _norm_sample("BAD-2", z_wb=7.5, profile_rev=2),
        ]
        rep = self.svc.evaluate_batch("b-halt", batch, policy=self.policy)
        self.assertTrue(rep.batch_halted)
        self.assertGreater(rep.quarantine_ratio, self.policy.max_quarantine_ratio)

    def test_empty_batch_passes_without_error(self) -> None:
        rep = self.svc.evaluate_batch("b-empty", [], policy=self.policy)
        self.assertFalse(rep.batch_halted)
        self.assertEqual(rep.quarantined_count, 0)
        self.assertEqual(rep.decisions, ())

    def test_invalid_policy_thresholds_raise(self) -> None:
        with self.assertRaises(ValueError):
            ScorchGuardPolicy(z_attenuation_start=5.0, z_quarantine_cutoff=3.0).validate()
        with self.assertRaises(ValueError):
            ScorchGuardPolicy(max_quarantine_ratio=0.0).validate()


if __name__ == "__main__":
    unittest.main()
