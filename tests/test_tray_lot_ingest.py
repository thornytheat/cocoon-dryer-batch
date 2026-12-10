"""Unit tests for tray_lot_ingest causal filtering, masking, and ordering."""

from __future__ import annotations

import math
import unittest

from cocoon_dryer_batch.tray_lot_ingest import (
    IngestWindowPolicy,
    TrayLotIngestService,
    TraySample,
    inject_padding_trays,
    partition_by_tier,
    split_micro_batches,
)


def _sample(
    lot_id: str = "L1",
    tier_id: int = 1,
    tray_index: int = 1,
    stage_ts: int = 1200,
    wet_bulb_c: float = 62.0,
    mass_loss_g: float = 18.0,
    airflow_mps: float = 1.8,
    weight_kg: float = 4.0,
    is_padding: bool = False,
    sensor_ok: bool = True,
) -> TraySample:
    return TraySample(
        lot_id=lot_id,
        tier_id=tier_id,
        tray_index=tray_index,
        stage_ts=stage_ts,
        wet_bulb_c=wet_bulb_c,
        mass_loss_g=mass_loss_g,
        airflow_mps=airflow_mps,
        weight_kg=weight_kg,
        is_padding=is_padding,
        sensor_ok=sensor_ok,
    )


class TestTrayLotIngest(unittest.TestCase):
    """Verify causal windowing, padding isolation, and canonical digest invariance."""

    def setUp(self) -> None:
        self.svc = TrayLotIngestService()

    def test_causal_cutoff_rejects_future_drying_stage(self) -> None:
        samples = [
            _sample("A", stage_ts=1000),
            _sample("B", stage_ts=2400),
            _sample("FUTURE", stage_ts=2401, wet_bulb_c=85.0),
            _sample("BEFORE", stage_ts=99),
        ]
        policy = IngestWindowPolicy(cutoff_ts=2400, min_stage_ts=100)
        res = self.svc.ingest(samples, policy=policy, batch_key="causal-1")
        self.assertEqual([s.lot_id for s in res.active_samples], ["A", "B"])
        self.assertEqual(res.dropped_future_count, 1)
        self.assertEqual(res.dropped_before_window_count, 1)

    def test_padding_and_disabled_trays_have_zero_contribution(self) -> None:
        base = [
            _sample("L1", tier_id=1, tray_index=1, stage_ts=1200),
            _sample("L2", tier_id=2, tray_index=1, stage_ts=1500),
        ]
        policy = IngestWindowPolicy(cutoff_ts=3000)
        clean = self.svc.ingest(base, policy=policy, batch_key="mask-check")
        padded = inject_padding_trays(base, pad_count=5, future_cutoff_ts=3000)
        extra_bad = list(padded) + [
            _sample("ZERO-WT", weight_kg=0.0),
            _sample("BAD-SENSOR", sensor_ok=False),
            _sample("SENTINEL", wet_bulb_c=-99.9),
            _sample("NAN-VAL", mass_loss_g=math.nan),
        ]
        dirty = self.svc.ingest(extra_bad, policy=policy, batch_key="mask-check")
        self.assertEqual(clean.active_samples, dirty.active_samples)
        self.assertEqual(clean.canonical_digest, dirty.canonical_digest)
        self.assertGreaterEqual(dirty.dropped_masked_count, 7)
        self.assertGreaterEqual(dirty.dropped_invalid_count, 2)

    def test_canonical_ordering_invariant_to_arrival_permutation(self) -> None:
        items = [
            _sample("Z", tier_id=3, tray_index=2, stage_ts=2000),
            _sample("A", tier_id=1, tray_index=1, stage_ts=1000),
            _sample("M", tier_id=2, tray_index=1, stage_ts=1500),
            _sample("B", tier_id=1, tray_index=2, stage_ts=1100),
        ]
        policy = IngestWindowPolicy(cutoff_ts=3000)
        res_a = self.svc.ingest(items, policy=policy, batch_key="ord")
        res_b = self.svc.ingest(list(reversed(items)), policy=policy, batch_key="ord")
        self.assertEqual(res_a.canonical_digest, res_b.canonical_digest)
        self.assertEqual(
            [s.lot_id for s in res_a.active_samples],
            ["A", "B", "M", "Z"],
        )

    def test_duplicate_canonical_keys_deduplicated_deterministically(self) -> None:
        s1 = _sample("DUP", tier_id=1, tray_index=2, stage_ts=1200, wet_bulb_c=61.0)
        s2 = _sample("DUP", tier_id=1, tray_index=2, stage_ts=1200, wet_bulb_c=62.5)
        policy = IngestWindowPolicy(cutoff_ts=3000, deduplicate_keys=True)
        r1 = self.svc.ingest([s1, s2], policy=policy)
        r2 = self.svc.ingest([s2, s1], policy=policy)
        self.assertEqual(len(r1.active_samples), 1)
        self.assertEqual(r1.dropped_duplicate_count, 1)
        self.assertEqual(r1.canonical_digest, r2.canonical_digest)

    def test_partition_by_tier_and_micro_batch_stream_parity(self) -> None:
        items = [
            _sample(f"L{i}", tier_id=(i % 3) + 1, tray_index=i, stage_ts=800 + i * 50)
            for i in range(9)
        ]
        policy = IngestWindowPolicy(cutoff_ts=3000)
        full = self.svc.ingest(items, policy=policy, batch_key="stream")
        chunks = split_micro_batches(items, micro_batch_size=2)
        streamed = self.svc.ingest_micro_stream(chunks, policy=policy, batch_key="stream")
        self.assertEqual(full.canonical_digest, streamed.canonical_digest)
        grouped = partition_by_tier(full.active_samples)
        self.assertEqual(list(grouped.keys()), [1, 2, 3])
        self.assertEqual(sum(len(v) for v in grouped.values()), 9)

    def test_invalid_policy_and_roundtrip_serialization(self) -> None:
        bad_policy = IngestWindowPolicy(cutoff_ts=100, min_stage_ts=200)
        with self.assertRaises(ValueError):
            self.svc.ingest([], policy=bad_policy)
        item = _sample("RT-1", tier_id=2, tray_index=4, stage_ts=1600)
        self.assertEqual(TraySample.from_dict(item.to_dict()), item)

    def test_empty_input_produces_safe_empty_batch(self) -> None:
        res = self.svc.ingest([], policy=IngestWindowPolicy(cutoff_ts=1000))
        self.assertEqual(res.active_samples, ())
        self.assertEqual(res.tier_counts, ())
        self.assertEqual(res.total_dropped(), 0)


if __name__ == "__main__":
    unittest.main()
