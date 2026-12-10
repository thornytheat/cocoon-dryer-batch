"""Unit tests for Fraction-backed exact oven_zone_reduce invariance."""

from __future__ import annotations

import random
import unittest

from cocoon_dryer_batch.moisture_curve_norm import MoistureCurveNormService
from cocoon_dryer_batch.oven_zone_reduce import (
    OvenZoneReduceService,
    ReductionScaleConfig,
)
from cocoon_dryer_batch.tray_lot_ingest import TraySample


def _build_samples(count: int = 18, seed: int = 17) -> tuple[TraySample, ...]:
    rng = random.Random(seed)
    return tuple(
        TraySample(
            lot_id=f"Z-{i}",
            tier_id=(i % 3) + 1,
            tray_index=(i // 3) + 1,
            stage_ts=1000 + i * 30,
            wet_bulb_c=round(60.0 + rng.uniform(0.1, 4.5), 4),
            mass_loss_g=round(16.5 + rng.uniform(0.1, 3.2), 4),
            airflow_mps=round(1.6 + rng.uniform(0.01, 0.4), 4),
            weight_kg=round(3.5 + rng.uniform(0.1, 1.5), 4),
        )
        for i in range(count)
    )


class TestOvenZoneReduce(unittest.TestCase):
    """Verify exact monoid parity across topologies and lossless late retraction."""

    def setUp(self) -> None:
        self.norm = MoistureCurveNormService()
        self.reduce = OvenZoneReduceService()
        self.cfg = ReductionScaleConfig(quant_scale=1_000_000)

    def test_single_micro_full_shuffled_multizone_exact_parity(self) -> None:
        raw = _build_samples(18, seed=17)
        normed, _ = self.norm.normalize_batch(raw)

        full = self.reduce.reduce_tree([normed], config=self.cfg)
        single = self.reduce.reduce_tree([(x,) for x in normed], config=self.cfg)
        micro3 = self.reduce.reduce_tree(
            [normed[i : i + 3] for i in range(0, len(normed), 3)],
            config=self.cfg,
        )
        rng = random.Random(99)
        shuffled = list(normed)
        rng.shuffle(shuffled)
        shuf_res = self.reduce.reduce_tree([shuffled], config=self.cfg)

        by_zone = [
            tuple(x for x in normed if x.source.tier_id == tid)
            for tid in (1, 2, 3)
        ]
        zone_res = self.reduce.reduce_tree(by_zone, config=self.cfg)

        for candidate in (single, micro3, shuf_res, zone_res):
            self.assertEqual(candidate.exact_digest, full.exact_digest)
            self.assertEqual(candidate.mean_wet_bulb_c, full.mean_wet_bulb_c)
            self.assertEqual(candidate.mean_mass_loss_g, full.mean_mass_loss_g)
            self.assertEqual(candidate.mean_airflow_mps, full.mean_airflow_mps)
            self.assertEqual(candidate.total_weight_exact, full.total_weight_exact)

    def test_exact_late_tray_retraction_restores_original_digest(self) -> None:
        base_norm, _ = self.norm.normalize_batch(_build_samples(12, seed=21))
        late_norm, _ = self.norm.normalize_batch(_build_samples(5, seed=88))

        base_map = self.reduce.summarize_partition(base_norm, config=self.cfg)
        late_map = self.reduce.summarize_partition(late_norm, config=self.cfg)
        combined = self.reduce.merge_maps(base_map, late_map)
        retracted = self.reduce.retract_zone_maps(combined, late_map)

        self.assertEqual(
            self.reduce.finalize(base_map).exact_digest,
            self.reduce.finalize(retracted).exact_digest,
        )
        self.assertEqual(
            self.reduce.finalize(base_map).total_weight_exact,
            self.reduce.finalize(retracted).total_weight_exact,
        )

    def test_padding_samples_skipped_even_if_passed_directly(self) -> None:
        raw = list(_build_samples(6, seed=33))
        normed, _ = self.norm.normalize_batch(raw)
        pad_tray = TraySample(
            lot_id="PAD",
            tier_id=1,
            tray_index=99,
            stage_ts=1200,
            wet_bulb_c=999.0,
            mass_loss_g=999.0,
            airflow_mps=9.9,
            weight_kg=10.0,
            is_padding=True,
        )
        pad_norm = normed[0].__class__(
            source=pad_tray,
            z_wet_bulb=10.0,
            z_mass_loss=10.0,
            z_airflow=10.0,
            confidence_weight=0.5,
            thermal_margin_c=-900.0,
        )
        r_clean = self.reduce.reduce_tree([normed], config=self.cfg)
        r_pad = self.reduce.reduce_tree([list(normed) + [pad_norm]], config=self.cfg)
        self.assertEqual(r_clean.exact_digest, r_pad.exact_digest)

    def test_json_roundtrip_preserves_exact_rationals(self) -> None:
        normed, _ = self.norm.normalize_batch(_build_samples(9, seed=44))
        zone_map = self.reduce.summarize_partition(normed, config=self.cfg)
        encoded = self.reduce.serialize_zone_map(zone_map)
        restored = self.reduce.deserialize_zone_map(encoded)
        self.assertEqual(
            self.reduce.finalize(zone_map).exact_digest,
            self.reduce.finalize(restored).exact_digest,
        )

    def test_merge_mismatched_zone_id_raises(self) -> None:
        normed, _ = self.norm.normalize_batch(_build_samples(6, seed=55))
        zone_map = self.reduce.summarize_partition(normed, config=self.cfg)
        with self.assertRaises(ValueError):
            self.reduce.merge_zone_summaries(zone_map[1], zone_map[2])

    def test_empty_partition_reduction_is_safe(self) -> None:
        res = self.reduce.reduce_tree([], config=self.cfg)
        self.assertEqual(res.total_active, 0)
        self.assertEqual(res.mean_wet_bulb_c, 0.0)
        self.assertEqual(res.zone_summaries, ())

    def test_retract_entire_zone_clears_zone_cleanly(self) -> None:
        normed, _ = self.norm.normalize_batch(_build_samples(6, seed=66))
        zmap = self.reduce.summarize_partition(normed, config=self.cfg)
        emptied = self.reduce.retract_zone_maps(zmap, zmap)
        res = self.reduce.finalize(emptied)
        self.assertEqual(res.total_active, 0)
        self.assertEqual(res.zone_summaries, ())


if __name__ == "__main__":
    unittest.main()
