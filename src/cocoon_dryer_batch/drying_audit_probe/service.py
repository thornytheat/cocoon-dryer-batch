"""Multi-topology parity verifier and tracemalloc linear-memory probe."""

from __future__ import annotations

import random
import time
import tracemalloc
from typing import Sequence

from ..airflow_step_acc.contracts import StepAccConfig
from ..airflow_step_acc.service import AirflowStepAccService, initial_weight_state
from ..moisture_curve_norm.contracts import NormConfig, NormalizedTraySample
from ..moisture_curve_norm.service import MoistureCurveNormService
from ..oven_zone_reduce.contracts import OvenReductionResult, ReductionScaleConfig
from ..oven_zone_reduce.service import OvenZoneReduceService
from ..scorch_drift_guard.contracts import ScorchGuardPolicy
from ..scorch_drift_guard.service import ScorchDriftGuardService
from ..silk_ckpt_store.service import SilkCkptStore
from ..tray_lot_ingest.contracts import IngestWindowPolicy, TraySample
from ..tray_lot_ingest.service import (
    TrayLotIngestService,
    inject_padding_trays,
    partition_by_tier,
)
from .contracts import (
    FaultReplaySummary,
    MemoryBaselineReport,
    MemoryScaleSample,
    ParityAuditReport,
    TopologyParityCase,
)


def generate_synthetic_drying_lot(
    count: int = 24, seed: int = 42, tiers: int = 3, cutoff_ts: int = 3600
) -> tuple[TraySample, ...]:
    """Generate deterministic multi-tier cocoon drying sensor telemetry."""
    rng = random.Random(seed)
    items: list[TraySample] = []
    for idx in range(count):
        tier_id = (idx % tiers) + 1
        items.append(
            TraySample(
                lot_id=f"LOT-{seed}-{idx:04d}", tier_id=tier_id, tray_index=(idx // tiers) + 1,
                stage_ts=600 + ((idx * 97) % max(1, cutoff_ts - 600)),
                wet_bulb_c=round(60.5 + tier_id * 0.7 + rng.uniform(-1.2, 1.2), 3),
                mass_loss_g=round(17.2 + tier_id * 0.5 + rng.uniform(-0.8, 0.9), 3),
                airflow_mps=round(1.85 - tier_id * 0.04 + rng.uniform(-0.08, 0.08), 3),
                weight_kg=round(3.8 + rng.uniform(0.1, 1.1), 3),
            )
        )
    return tuple(items)


class DryingAuditProbeService:
    """Verifies topology invariance, fault isolation, and linear memory bounds."""

    def __init__(self) -> None:
        self._ingest = TrayLotIngestService()
        self._norm = MoistureCurveNormService()
        self._reduce = OvenZoneReduceService()
        self._acc = AirflowStepAccService()
        self._guard = ScorchDriftGuardService()

    def _run_partitioned(
        self, partitions: Sequence[Sequence[NormalizedTraySample]],
        r_cfg: ReductionScaleConfig, a_cfg: StepAccConfig,
    ) -> tuple[OvenReductionResult, tuple[float, float, float]]:
        global_red = self._reduce.reduce_tree(partitions, config=r_cfg)
        micro_reds = [
            self._reduce.finalize(self._reduce.summarize_partition(chunk, config=r_cfg))
            for chunk in partitions if chunk
        ]
        receipt = self._acc.apply_micro_batches(initial_weight_state(), micro_reds, 0, config=a_cfg)
        return global_red, receipt.state.weights

    def _check_retraction(self, base_norm: Sequence[NormalizedTraySample], r_cfg: ReductionScaleConfig) -> bool:
        extra_raw = generate_synthetic_drying_lot(count=6, seed=99, tiers=3, cutoff_ts=3600)
        extra_norm, _ = self._norm.normalize_batch(extra_raw)
        base_map = self._reduce.summarize_partition(base_norm, config=r_cfg)
        extra_map = self._reduce.summarize_partition(extra_norm, config=r_cfg)
        merged = self._reduce.merge_maps(base_map, extra_map)
        retracted = self._reduce.retract_zone_maps(merged, extra_map)
        return self._reduce.finalize(base_map).exact_digest == self._reduce.finalize(retracted).exact_digest

    def _check_rollback_isolation(
        self, base_norm: Sequence[NormalizedTraySample], r_cfg: ReductionScaleConfig, a_cfg: StepAccConfig
    ) -> bool:
        store = SilkCkptStore(db_path=":memory:")
        try:
            full_red, full_weights = self._run_partitioned([base_norm], r_cfg, a_cfg)
            base_map = self._reduce.summarize_partition(base_norm, config=r_cfg)
            first_state = self._acc.apply_micro_batches(initial_weight_state(), [full_red], 0, config=a_cfg).state
            store.commit_batch(
                "probe-b1", 0, first_state, full_red.total_active, 0,
                full_red.exact_digest, full_red.exact_digest, self._reduce.serialize_zone_map(base_map),
            )
            dirty = self._acc.accumulate_micro_reduction(store.get_head_state(), full_red, 1, config=a_cfg).state
            if not dirty.has_pending_accum():
                return False
            rb = store.rollback_to_revision(0)
            if not rb.ok or rb.weight_state.has_pending_accum():
                return False
            replay = self._acc.apply_micro_batches(rb.weight_state, [full_red], 0, config=a_cfg)
            return replay.accepted and replay.state.weights == full_weights
        finally:
            store.close()

    def run_parity_audit(
        self, samples: Sequence[TraySample] | None = None, cutoff_ts: int = 3600,
        norm_cfg: NormConfig | None = None, reduce_cfg: ReductionScaleConfig | None = None,
        acc_cfg: StepAccConfig | None = None,
    ) -> ParityAuditReport:
        """Compare 6 execution topologies for exact digest and weight equivalence."""
        raw = tuple(samples) if samples is not None else generate_synthetic_drying_lot(24)
        policy = IngestWindowPolicy(cutoff_ts=cutoff_ts)
        n_cfg, r_cfg, a_cfg = norm_cfg or NormConfig(), reduce_cfg or ReductionScaleConfig(), acc_cfg or StepAccConfig()
        g_pol = ScorchGuardPolicy()

        def prep(items: Sequence[TraySample], key: str) -> tuple[NormalizedTraySample, ...]:
            ing = self._ingest.ingest(items, policy=policy, batch_key=key)
            norm, _ = self._norm.normalize_batch(ing.active_samples, config=n_cfg)
            return self._guard.evaluate_batch(key, norm, policy=g_pol).accepted_samples

        clean_norm = prep(raw, "parity-full")
        shuffled_raw = list(raw)
        random.Random(2026).shuffle(shuffled_raw)
        shuf_clean = prep(shuffled_raw, "parity-shuf")
        pad_clean = prep(inject_padding_trays(raw, pad_count=6, future_cutoff_ts=cutoff_ts), "parity-pad")

        norm_by_lot = {item.source.lot_id: item for item in clean_norm}
        by_tier = partition_by_tier(tuple(item.source for item in clean_norm))
        tier_parts = [tuple(norm_by_lot[s.lot_id] for s in ts) for ts in by_tier.values()]
        micro_parts = tuple(clean_norm[i : i + 3] for i in range(0, len(clean_norm), 3))
        single_parts = tuple((item,) for item in clean_norm)

        topologies: list[tuple[str, Sequence[Sequence[NormalizedTraySample]]]] = [
            ("full_batch", [clean_norm]), ("single_item", single_parts),
            ("micro_batch_3", micro_parts), ("shuffled_order", [shuf_clean]),
            ("multi_zone_split", tier_parts), ("padded_with_sentinels", [pad_clean]),
        ]
        base_red, base_w = self._run_partitioned([clean_norm], r_cfg, a_cfg)
        cases: list[TopologyParityCase] = []
        all_ok = True

        for name, parts in topologies:
            red, weights = self._run_partitioned(parts, r_cfg, a_cfg)
            diff = max(
                max(abs(a - b) for a, b in zip(base_w, weights)),
                abs(base_red.mean_wet_bulb_c - red.mean_wet_bulb_c),
                abs(base_red.mean_mass_loss_g - red.mean_mass_loss_g),
                abs(base_red.mean_airflow_mps - red.mean_airflow_mps),
            )
            passed = red.exact_digest == base_red.exact_digest and diff == 0.0
            all_ok = all_ok and passed
            cases.append(
                TopologyParityCase(
                    name, red.exact_digest, red.total_active, red.mean_wet_bulb_c,
                    red.mean_mass_loss_g, red.mean_airflow_mps, weights, diff, passed,
                )
            )

        ret_ok = self._check_retraction(clean_norm, r_cfg)
        rb_ok = self._check_rollback_isolation(clean_norm, r_cfg, a_cfg)
        return ParityAuditReport(base_red.exact_digest, all_ok and ret_ok and rb_ok, tuple(cases), ret_ok, rb_ok)

    def measure_linear_memory(self, sizes: Sequence[int] = (40, 120, 240)) -> MemoryBaselineReport:
        """Measure peak heap allocation across growing lot sizes using tracemalloc."""
        policy, r_cfg = IngestWindowPolicy(cutoff_ts=3600), ReductionScaleConfig()
        measurements: list[MemoryScaleSample] = []
        for size in sizes:
            raw = generate_synthetic_drying_lot(count=size, seed=7 + size)
            was_tracing = tracemalloc.is_tracing()
            if not was_tracing:
                tracemalloc.start()
            tracemalloc.reset_peak()
            t0 = time.perf_counter()
            ing = self._ingest.ingest(raw, policy=policy, batch_key=f"mem-{size}")
            norm_all, _ = self._norm.normalize_batch(ing.active_samples)
            self._reduce.reduce_tree([norm_all[i : i + 16] for i in range(0, len(norm_all), 16)], config=r_cfg)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            _, peak_bytes = tracemalloc.get_traced_memory()
            if not was_tracing:
                tracemalloc.stop()
            measurements.append(MemoryScaleSample(size, peak_bytes / 1024.0, elapsed_ms, peak_bytes / max(1, size)))

        growth = (
            measurements[-1].bytes_per_item / max(1.0, measurements[0].bytes_per_item)
            if len(measurements) >= 2 else 1.0
        )
        return MemoryBaselineReport(tuple(measurements), growth, growth <= 2.5)

    def run_fault_replay(self) -> FaultReplaySummary:
        """Execute combined parity, stale-revision, retraction, and memory checks."""
        parity = self.run_parity_audit()
        mem = self.measure_linear_memory(sizes=(40, 120, 240))
        ing = self._ingest.ingest(generate_synthetic_drying_lot(12, seed=11), IngestWindowPolicy(cutoff_ts=3600))
        norm, _ = self._norm.normalize_batch(ing.active_samples)
        red = self._reduce.reduce_tree([norm])
        stale = self._acc.accumulate_micro_reduction(initial_weight_state(revision=2, step_count=2), red, 1)
        return FaultReplaySummary(
            parity=parity,
            stale_revision_rejected=(not stale.accepted and stale.reason == "stale_revision"),
            late_retraction_exact=parity.retraction_exact,
            rollback_cleared_stale_accum=parity.rollback_isolated,
            memory_linear_ok=mem.linear_ok,
        )
