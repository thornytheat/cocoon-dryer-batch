"""Exact Fraction-backed quantized zone-tree reducer across oven drying tiers."""

from __future__ import annotations

import hashlib
import json
from fractions import Fraction
from typing import Mapping, Sequence

from ..moisture_curve_norm.contracts import NormalizedTraySample
from .contracts import (
    OvenReductionResult,
    QuantizedZoneSummary,
    ReductionScaleConfig,
)


def quantize_fraction(value: float, quant_scale: int) -> Fraction:
    """Map a finite float onto an exact fixed-point rational value."""
    return Fraction(round(value * quant_scale), quant_scale)


def fraction_to_pair(value: Fraction) -> tuple[int, int]:
    return (value.numerator, value.denominator)


def pair_to_fraction(pair: Sequence[int]) -> Fraction:
    return Fraction(int(pair[0]), int(pair[1]))


def _zero_zone(zone_id: int) -> QuantizedZoneSummary:
    zero = Fraction(0, 1)
    return QuantizedZoneSummary(zone_id, 0, zero, zero, zero, zero, zero)


def _compute_exact_digest(zones: Sequence[QuantizedZoneSummary]) -> str:
    hasher = hashlib.sha256()
    for z in sorted(zones, key=lambda item: item.zone_id):
        if z.active_count <= 0:
            continue
        fields = (
            str(z.zone_id), str(z.active_count),
            f"{z.weight_sum.numerator}/{z.weight_sum.denominator}",
            f"{z.wet_bulb_weighted_sum.numerator}/{z.wet_bulb_weighted_sum.denominator}",
            f"{z.mass_loss_weighted_sum.numerator}/{z.mass_loss_weighted_sum.denominator}",
            f"{z.airflow_weighted_sum.numerator}/{z.airflow_weighted_sum.denominator}",
            f"{z.z_energy_sum.numerator}/{z.z_energy_sum.denominator}",
        )
        hasher.update(("|".join(fields) + "\n").encode("utf-8"))
    return hasher.hexdigest()


class OvenZoneReduceService:
    """Exact commutative-associative zone reducer with lossless retraction."""

    def summarize_partition(
        self, samples: Sequence[NormalizedTraySample], config: ReductionScaleConfig | None = None
    ) -> dict[int, QuantizedZoneSummary]:
        """Summarize one micro-batch or tier shard into exact rational accumulators."""
        cfg = config or ReductionScaleConfig()
        cfg.validate()
        scale = cfg.quant_scale
        zero = Fraction(0, 1)
        acc: dict[int, list[object]] = {}

        for item in samples:
            src = item.source
            if src.is_padding or not src.sensor_ok or src.weight_kg <= 0.0:
                continue
            w_q = quantize_fraction(src.weight_kg, scale)
            wb_q = quantize_fraction(src.wet_bulb_c, scale)
            ml_q = quantize_fraction(src.mass_loss_g, scale)
            af_q = quantize_fraction(src.airflow_mps, scale)
            ze_q = quantize_fraction(
                item.z_wet_bulb ** 2 + item.z_mass_loss ** 2 + item.z_airflow ** 2, scale
            )
            slot = acc.get(src.tier_id)
            if slot is None:
                slot = [0, zero, zero, zero, zero, zero]
                acc[src.tier_id] = slot
            slot[0] = int(slot[0]) + 1
            slot[1] = slot[1] + w_q
            slot[2] = slot[2] + w_q * wb_q
            slot[3] = slot[3] + w_q * ml_q
            slot[4] = slot[4] + w_q * af_q
            slot[5] = slot[5] + ze_q

        return {
            zid: QuantizedZoneSummary(zid, int(s[0]), s[1], s[2], s[3], s[4], s[5])
            for zid, s in sorted(acc.items())
        }

    def merge_zone_summaries(self, left: QuantizedZoneSummary, right: QuantizedZoneSummary) -> QuantizedZoneSummary:
        if left.zone_id != right.zone_id:
            raise ValueError(f"Cannot merge mismatched zone ids {left.zone_id} and {right.zone_id}")
        return QuantizedZoneSummary(
            left.zone_id,
            left.active_count + right.active_count,
            left.weight_sum + right.weight_sum,
            left.wet_bulb_weighted_sum + right.wet_bulb_weighted_sum,
            left.mass_loss_weighted_sum + right.mass_loss_weighted_sum,
            left.airflow_weighted_sum + right.airflow_weighted_sum,
            left.z_energy_sum + right.z_energy_sum,
        )

    def merge_maps(
        self, left: Mapping[int, QuantizedZoneSummary], right: Mapping[int, QuantizedZoneSummary]
    ) -> dict[int, QuantizedZoneSummary]:
        merged: dict[int, QuantizedZoneSummary] = {}
        for zid in sorted(set(left.keys()) | set(right.keys())):
            lv, rv = left.get(zid), right.get(zid)
            if lv is not None and rv is not None:
                merged[zid] = self.merge_zone_summaries(lv, rv)
            elif lv is not None:
                merged[zid] = lv
            elif rv is not None:
                merged[zid] = rv
        return merged

    def reduce_tree(
        self, partitions: Sequence[Sequence[NormalizedTraySample]], config: ReductionScaleConfig | None = None
    ) -> OvenReductionResult:
        """Pairwise balanced tree reduction across arbitrary micro-batch splits."""
        cfg = config or ReductionScaleConfig()
        cfg.validate()
        if not partitions:
            return self.finalize({})
        level = [self.summarize_partition(chunk, config=cfg) for chunk in partitions]
        while len(level) > 1:
            next_level: list[dict[int, QuantizedZoneSummary]] = []
            for idx in range(0, len(level), 2):
                if idx + 1 < len(level):
                    next_level.append(self.merge_maps(level[idx], level[idx + 1]))
                else:
                    next_level.append(level[idx])
            level = next_level
        return self.finalize(level[0])

    def retract_zone_maps(
        self, aggregate: Mapping[int, QuantizedZoneSummary], retract_map: Mapping[int, QuantizedZoneSummary]
    ) -> dict[int, QuantizedZoneSummary]:
        """Exact lossless subtraction of a late-tray summary from aggregate state."""
        updated: dict[int, QuantizedZoneSummary] = {}
        for zid in sorted(set(aggregate.keys()) | set(retract_map.keys())):
            base = aggregate.get(zid, _zero_zone(zid))
            sub = retract_map.get(zid)
            if sub is None:
                if base.active_count > 0:
                    updated[zid] = base
                continue
            rem_count = base.active_count - sub.active_count
            rem_weight = base.weight_sum - sub.weight_sum
            if rem_count <= 0 or rem_weight <= 0:
                continue
            updated[zid] = QuantizedZoneSummary(
                zid, rem_count, rem_weight,
                base.wet_bulb_weighted_sum - sub.wet_bulb_weighted_sum,
                base.mass_loss_weighted_sum - sub.mass_loss_weighted_sum,
                base.airflow_weighted_sum - sub.airflow_weighted_sum,
                base.z_energy_sum - sub.z_energy_sum,
            )
        return updated

    def finalize(self, zone_map: Mapping[int, QuantizedZoneSummary]) -> OvenReductionResult:
        ordered = tuple(
            zone_map[zid] for zid in sorted(zone_map.keys())
            if zone_map[zid].active_count > 0 and zone_map[zid].weight_sum > 0
        )
        zero = Fraction(0, 1)
        total_active = sum(z.active_count for z in ordered)
        total_weight = sum((z.weight_sum for z in ordered), zero)
        wb_w = sum((z.wet_bulb_weighted_sum for z in ordered), zero)
        ml_w = sum((z.mass_loss_weighted_sum for z in ordered), zero)
        af_w = sum((z.airflow_weighted_sum for z in ordered), zero)
        ze_w = sum((z.z_energy_sum for z in ordered), zero)

        if total_active == 0 or total_weight <= 0:
            means = (0.0, 0.0, 0.0, 0.0)
        else:
            means = (
                float(wb_w / total_weight), float(ml_w / total_weight),
                float(af_w / total_weight), float(ze_w / total_active),
            )
        return OvenReductionResult(
            total_active, total_weight, wb_w, ml_w, af_w, ze_w,
            float(total_weight), means[0], means[1], means[2], means[3],
            ordered, _compute_exact_digest(ordered),
        )

    def serialize_zone_map(self, zone_map: Mapping[int, QuantizedZoneSummary]) -> str:
        payload = [zone_map[zid].to_dict() for zid in sorted(zone_map.keys())]
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))

    def deserialize_zone_map(self, raw_json: str) -> dict[int, QuantizedZoneSummary]:
        return {int(row["zone_id"]): QuantizedZoneSummary.from_dict(row) for row in json.loads(raw_json)}
