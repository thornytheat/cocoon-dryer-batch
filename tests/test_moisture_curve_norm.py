"""Unit tests for moisture_curve_norm shifted moments and extreme-heat safety."""

from __future__ import annotations

import math
import unittest

from cocoon_dryer_batch.moisture_curve_norm import (
    MoistureCurveNormService,
    NormConfig,
    compute_shifted_channel_moment,
    compute_stable_heat_weights,
)
from cocoon_dryer_batch.tray_lot_ingest import TraySample


def _tray(
    lot_id: str,
    tier_id: int,
    wet_bulb_c: float,
    mass_loss_g: float = 18.0,
    airflow_mps: float = 1.8,
) -> TraySample:
    return TraySample(
        lot_id=lot_id,
        tier_id=tier_id,
        tray_index=1,
        stage_ts=1200,
        wet_bulb_c=wet_bulb_c,
        mass_loss_g=mass_loss_g,
        airflow_mps=airflow_mps,
        weight_kg=4.0,
    )


class TestMoistureCurveNorm(unittest.TestCase):
    """Verify shift-invariant moments, degenerate guards, and extreme-heat stability."""

    def setUp(self) -> None:
        self.svc = MoistureCurveNormService()

    def test_large_offset_cancellation_safe_and_order_invariant(self) -> None:
        offset = 1_000_000_000.0
        vals = [offset + 0.001, offset + 0.002, offset + 0.003, offset + 0.004]
        m_fwd = compute_shifted_channel_moment(vals)
        m_rev = compute_shifted_channel_moment(list(reversed(vals)))
        expected_var = 0.00000125  # exact variance of [0.001..0.004]
        self.assertFalse(m_fwd.degenerate)
        self.assertAlmostEqual(m_fwd.variance, expected_var, places=12)
        self.assertEqual(m_fwd, m_rev)

    def test_zero_spread_and_empty_tier_guard(self) -> None:
        const_trays = [
            _tray("C1", tier_id=1, wet_bulb_c=62.0, mass_loss_g=18.0, airflow_mps=1.8),
            _tray("C2", tier_id=1, wet_bulb_c=62.0, mass_loss_g=18.0, airflow_mps=1.8),
        ]
        normed, profiles = self.svc.normalize_batch(
            const_trays,
            expected_tiers=[1, 2],
        )
        self.assertEqual(len(normed), 2)
        for item in normed:
            self.assertEqual(item.z_wet_bulb, 0.0)
            self.assertEqual(item.z_mass_loss, 0.0)
            self.assertEqual(item.z_airflow, 0.0)
        tier2 = [p for p in profiles if p.tier_id == 2][0]
        self.assertTrue(tier2.empty_tier)
        self.assertTrue(tier2.wet_bulb.degenerate)

    def test_extreme_heat_confidence_weights_no_overflow_or_underflow(self) -> None:
        extreme_temps = [65.0, 12000.0, -9000.0, 66.0]
        weights = compute_stable_heat_weights(extreme_temps, heat_reference_c=65.0, heat_scale_c=8.0)
        self.assertEqual(len(weights), 4)
        self.assertTrue(all(math.isfinite(w) and w >= 0.0 for w in weights))
        self.assertAlmostEqual(sum(weights), 1.0, places=12)
        self.assertGreater(weights[0], weights[1])
        self.assertGreater(weights[0], weights[2])

    def test_z_score_clipping_bounds_outliers(self) -> None:
        trays = [
            _tray("N1", 1, 60.0, 17.0, 1.8),
            _tray("N2", 1, 60.1, 17.1, 1.81),
            _tray("N3", 1, 60.2, 17.2, 1.82),
            _tray("N4", 1, 60.1, 17.0, 1.80),
            _tray("OUT", 1, 500.0, 17.1, 1.80),
        ]
        cfg = NormConfig(clip_z_abs=1.5)
        normed, _ = self.svc.normalize_batch(trays, config=cfg)
        for item in normed:
            self.assertLessEqual(item.max_abs_z(), 1.5)

    def test_single_sample_tier_falls_back_to_global_moments(self) -> None:
        trays = [
            _tray("T1A", 1, 60.0, 17.0, 1.9),
            _tray("T1B", 1, 64.0, 19.0, 1.7),
            _tray("T2SOLO", 2, 66.0, 20.0, 1.6),
        ]
        normed, profiles = self.svc.normalize_batch(trays)
        self.assertEqual(len(profiles), 2)
        solo = [n for n in normed if n.source.lot_id == "T2SOLO"][0]
        self.assertGreater(solo.z_wet_bulb, 0.0)
        self.assertTrue(math.isfinite(solo.confidence_weight))

    def test_empty_batch_returns_empty_profiles_cleanly(self) -> None:
        normed, profiles = self.svc.normalize_batch([], expected_tiers=[1, 3])
        self.assertEqual(normed, ())
        self.assertEqual([p.tier_id for p in profiles], [1, 3])
        self.assertTrue(all(p.empty_tier for p in profiles))

    def test_invalid_norm_config_raises(self) -> None:
        with self.assertRaises(ValueError):
            NormConfig(min_spread_eps=0.0).validate()
        with self.assertRaises(ValueError):
            NormConfig(heat_scale_c=-1.0).validate()


if __name__ == "__main__":
    unittest.main()
