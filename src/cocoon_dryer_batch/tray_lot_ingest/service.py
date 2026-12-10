"""Cocoon drying tray-lot ingestion with causal cutoff and mask isolation."""

from __future__ import annotations

import hashlib
import math
from collections import defaultdict
from typing import Sequence

from .contracts import IngestedLotBatch, IngestWindowPolicy, TraySample


def build_canonical_key(sample: TraySample) -> tuple[int, int, int, str]:
    """Build deterministic physical ordering key for a drying tray frame."""
    return (
        sample.tier_id,
        sample.tray_index,
        sample.stage_ts,
        sample.lot_id,
    )


def _full_sort_key(
    sample: TraySample,
) -> tuple[int, int, int, str, int, float, float, float, float]:
    """Full deterministic tie-breaker key independent of input arrival order."""
    return (
        sample.tier_id,
        sample.tray_index,
        sample.stage_ts,
        sample.lot_id,
        sample.profile_rev,
        sample.wet_bulb_c,
        sample.mass_loss_g,
        sample.airflow_mps,
        sample.weight_kg,
    )


def _is_finite_sample(sample: TraySample) -> bool:
    """Verify all numeric telemetry fields are finite floating-point numbers."""
    return (
        math.isfinite(sample.wet_bulb_c)
        and math.isfinite(sample.mass_loss_g)
        and math.isfinite(sample.airflow_mps)
        and math.isfinite(sample.weight_kg)
    )


def _is_sentinel_reading(sample: TraySample, policy: IngestWindowPolicy) -> bool:
    """Detect disconnected sensor sentinel codes configured by the oven PLC."""
    if sample.wet_bulb_c <= policy.sentinel_temp_floor_c:
        return True
    if sample.mass_loss_g <= policy.sentinel_mass_floor_g:
        return True
    if sample.airflow_mps < 0.0:
        return True
    return False


def _compute_canonical_digest(samples: Sequence[TraySample]) -> str:
    """Compute SHA-256 digest strictly over active canonical tray frames."""
    hasher = hashlib.sha256()
    for item in samples:
        row = (
            f"{item.tier_id}|{item.tray_index}|{item.stage_ts}|{item.lot_id}|"
            f"{item.profile_rev}|{round(item.wet_bulb_c, 6):.6f}|"
            f"{round(item.mass_loss_g, 6):.6f}|{round(item.airflow_mps, 6):.6f}|"
            f"{round(item.weight_kg, 6):.6f}\n"
        )
        hasher.update(row.encode("utf-8"))
    return hasher.hexdigest()


def partition_by_tier(samples: Sequence[TraySample]) -> dict[int, tuple[TraySample, ...]]:
    """Group tray frames by vertical drying tier in canonical order."""
    grouped: dict[int, list[TraySample]] = defaultdict(list)
    for sample in sorted(samples, key=_full_sort_key):
        grouped[sample.tier_id].append(sample)
    return {
        tier_id: tuple(grouped[tier_id])
        for tier_id in sorted(grouped.keys())
    }


def split_micro_batches(
    samples: Sequence[TraySample],
    micro_batch_size: int,
) -> tuple[tuple[TraySample, ...], ...]:
    """Slice a sequence of tray samples into deterministic micro-batches."""
    if micro_batch_size <= 0:
        raise ValueError("micro_batch_size must be positive")
    if not samples:
        return ()
    chunks: list[tuple[TraySample, ...]] = []
    for idx in range(0, len(samples), micro_batch_size):
        chunks.append(tuple(samples[idx : idx + micro_batch_size]))
    return tuple(chunks)


def inject_padding_trays(
    samples: Sequence[TraySample],
    pad_count: int = 3,
    future_cutoff_ts: int | None = None,
) -> tuple[TraySample, ...]:
    """Augment a lot with inert padding slots and optional future-stage frames."""
    augmented = list(samples)
    base_ts = min((s.stage_ts for s in samples), default=600)
    for idx in range(pad_count):
        augmented.append(
            TraySample(
                lot_id=f"PAD-EMPTY-{idx}",
                tier_id=(idx % 3) + 1,
                tray_index=900 + idx,
                stage_ts=base_ts + idx,
                wet_bulb_c=140.0 + idx * 10.0,
                mass_loss_g=999.0,
                airflow_mps=0.0,
                weight_kg=0.0,
                is_padding=True,
                sensor_ok=False,
                profile_rev=1,
            )
        )
    if future_cutoff_ts is not None:
        augmented.append(
            TraySample(
                lot_id="FUTURE-LEAK-0",
                tier_id=1,
                tray_index=950,
                stage_ts=future_cutoff_ts + 300,
                wet_bulb_c=78.5,
                mass_loss_g=42.0,
                airflow_mps=1.2,
                weight_kg=5.0,
                is_padding=False,
                sensor_ok=True,
                profile_rev=1,
            )
        )
    return tuple(augmented)


class TrayLotIngestService:
    """Filters, validates, and canonically orders cocoon drying tray lots."""

    def ingest(
        self,
        samples: Sequence[TraySample],
        policy: IngestWindowPolicy,
        batch_key: str = "",
    ) -> IngestedLotBatch:
        """Apply causal stage cutoff, mask exclusion, and canonical sorting."""
        policy.validate()
        candidates: list[TraySample] = []
        dropped_future = 0
        dropped_before = 0
        dropped_masked = 0
        dropped_invalid = 0

        for sample in samples:
            if sample.is_padding or not sample.sensor_ok:
                dropped_masked += 1
                continue
            if sample.tier_id < 1 or sample.tray_index < 0:
                dropped_invalid += 1
                continue
            if not _is_finite_sample(sample):
                dropped_invalid += 1
                continue
            if sample.weight_kg <= policy.min_weight_kg:
                dropped_masked += 1
                continue
            if _is_sentinel_reading(sample, policy):
                dropped_invalid += 1
                continue
            if sample.stage_ts > policy.cutoff_ts:
                dropped_future += 1
                continue
            if sample.stage_ts < policy.min_stage_ts:
                dropped_before += 1
                continue
            candidates.append(sample)

        ordered = sorted(candidates, key=_full_sort_key)
        active: list[TraySample] = []
        dropped_duplicate = 0
        seen_keys: set[tuple[int, int, int, str]] = set()

        for sample in ordered:
            key = build_canonical_key(sample)
            if policy.deduplicate_keys:
                if key in seen_keys:
                    dropped_duplicate += 1
                    continue
                seen_keys.add(key)
            active.append(sample)

        tier_counter: dict[int, int] = defaultdict(int)
        for sample in active:
            tier_counter[sample.tier_id] += 1

        tier_counts = tuple(sorted(tier_counter.items()))
        digest = _compute_canonical_digest(active)
        resolved_key = batch_key or f"lot-{digest[:12]}"

        return IngestedLotBatch(
            batch_key=resolved_key,
            cutoff_ts=policy.cutoff_ts,
            active_samples=tuple(active),
            dropped_future_count=dropped_future,
            dropped_before_window_count=dropped_before,
            dropped_masked_count=dropped_masked,
            dropped_invalid_count=dropped_invalid,
            dropped_duplicate_count=dropped_duplicate,
            tier_counts=tier_counts,
            canonical_digest=digest,
        )

    def ingest_micro_stream(
        self,
        micro_batches: Sequence[Sequence[TraySample]],
        policy: IngestWindowPolicy,
        batch_key: str = "",
    ) -> IngestedLotBatch:
        """Ingest partitioned micro-batches and produce an order-invariant lot."""
        flattened: list[TraySample] = []
        for chunk in micro_batches:
            flattened.extend(chunk)
        return self.ingest(flattened, policy=policy, batch_key=batch_key)
