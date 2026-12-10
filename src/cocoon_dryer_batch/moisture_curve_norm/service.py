"""Offset-shifted centered standardization and overflow-safe heat weighting."""

from __future__ import annotations

import math
from collections import defaultdict
from fractions import Fraction
from typing import Sequence

from ..tray_lot_ingest.contracts import TraySample
from .contracts import (
    ChannelMoment,
    NormConfig,
    NormalizedTraySample,
    TierNormProfile,
)

_EXP_LOWER_CLAMP = -700.0


def _to_exact(value: float, quant_scale: int) -> Fraction:
    """Convert finite float to a quantized exact rational number."""
    return Fraction(round(value * quant_scale), quant_scale)


def _empty_moment() -> ChannelMoment:
    """Construct a safe degenerate moment for empty tiers."""
    return ChannelMoment(
        count=0,
        anchor=0.0,
        mean=0.0,
        variance=0.0,
        stddev=0.0,
        min_val=0.0,
        max_val=0.0,
        degenerate=True,
    )


def compute_shifted_channel_moment(
    values: Sequence[float],
    min_spread_eps: float = 1e-9,
    quant_scale: int = 1_000_000,
) -> ChannelMoment:
    """Compute cancellation-safe, order-invariant centered channel moments.

    Each value is first shifted by the order-invariant minimum anchor so large
    baseline offsets do not erase small variations. Shifted sums and squared
    centered deviations are accumulated in exact rational arithmetic.
    """
    n = len(values)
    if n == 0:
        return _empty_moment()

    ordered_vals = sorted(values)
    anchor_val = ordered_vals[0]
    max_val = ordered_vals[-1]

    anchor_q = _to_exact(anchor_val, quant_scale)
    shifted_q = [_to_exact(v - anchor_val, quant_scale) for v in ordered_vals]

    shifted_sum = sum(shifted_q, Fraction(0, 1))
    shifted_mean = shifted_sum / n
    exact_mean = anchor_q + shifted_mean

    sq_dev_sum = Fraction(0, 1)
    for delta in shifted_q:
        centered = delta - shifted_mean
        sq_dev_sum += centered * centered

    exact_var = sq_dev_sum / n
    var_float = float(exact_var)
    if var_float < 0.0:
        var_float = 0.0
    std_float = math.sqrt(var_float)
    degenerate = n < 2 or std_float < min_spread_eps

    return ChannelMoment(
        count=n,
        anchor=float(anchor_q),
        mean=float(exact_mean),
        variance=var_float,
        stddev=0.0 if degenerate else std_float,
        min_val=float(anchor_val),
        max_val=float(max_val),
        degenerate=degenerate,
    )


def compute_stable_heat_weights(
    temperatures_c: Sequence[float],
    heat_reference_c: float = 65.0,
    heat_scale_c: float = 8.0,
) -> tuple[float, ...]:
    """Compute overflow/underflow-safe normalized thermal confidence weights.

    Logits are shifted by the batch maximum before exponentiation and clamped
    at the lower tail so extreme scorch or sub-zero temperatures remain finite.
    """
    n = len(temperatures_c)
    if n == 0:
        return ()
    if n == 1:
        return (1.0,)

    logits = [
        -abs(temp - heat_reference_c) / heat_scale_c
        for temp in temperatures_c
    ]
    max_logit = max(logits)
    exps = [
        math.exp(max(logit - max_logit, _EXP_LOWER_CLAMP))
        for logit in logits
    ]
    denom = math.fsum(exps)
    if denom <= 0.0 or not math.isfinite(denom):
        uniform = 1.0 / n
        return tuple(uniform for _ in range(n))
    return tuple(val / denom for val in exps)


def _safe_z_score(value: float, moment: ChannelMoment, clip_abs: float) -> float:
    """Project raw reading onto a bounded z-score with zero-spread guard."""
    if moment.degenerate or moment.stddev <= 0.0:
        return 0.0
    raw = (value - moment.mean) / moment.stddev
    if not math.isfinite(raw):
        return 0.0
    if raw > clip_abs:
        return clip_abs
    if raw < -clip_abs:
        return -clip_abs
    return raw


class MoistureCurveNormService:
    """Standardizes multi-tier cocoon drying readings safely across scales."""

    def build_tier_profile(
        self,
        tier_id: int,
        tier_samples: Sequence[TraySample],
        config: NormConfig | None = None,
    ) -> TierNormProfile:
        """Build centered channel moment profile for a single drying tier."""
        cfg = config or NormConfig()
        cfg.validate()
        if not tier_samples:
            empty = _empty_moment()
            return TierNormProfile(
                tier_id=tier_id,
                sample_count=0,
                wet_bulb=empty,
                mass_loss=empty,
                airflow=empty,
                empty_tier=True,
            )

        wb_moment = compute_shifted_channel_moment(
            [s.wet_bulb_c for s in tier_samples],
            min_spread_eps=cfg.min_spread_eps,
            quant_scale=cfg.quant_scale,
        )
        ml_moment = compute_shifted_channel_moment(
            [s.mass_loss_g for s in tier_samples],
            min_spread_eps=cfg.min_spread_eps,
            quant_scale=cfg.quant_scale,
        )
        af_moment = compute_shifted_channel_moment(
            [s.airflow_mps for s in tier_samples],
            min_spread_eps=cfg.min_spread_eps,
            quant_scale=cfg.quant_scale,
        )
        return TierNormProfile(
            tier_id=tier_id,
            sample_count=len(tier_samples),
            wet_bulb=wb_moment,
            mass_loss=ml_moment,
            airflow=af_moment,
            empty_tier=False,
        )

    def normalize_batch(
        self,
        samples: Sequence[TraySample],
        config: NormConfig | None = None,
        expected_tiers: Sequence[int] | None = None,
    ) -> tuple[tuple[NormalizedTraySample, ...], tuple[TierNormProfile, ...]]:
        """Standardize all active samples per tier and attach confidence weights."""
        cfg = config or NormConfig()
        cfg.validate()

        grouped: dict[int, list[TraySample]] = defaultdict(list)
        for sample in samples:
            grouped[sample.tier_id].append(sample)

        tier_ids = set(grouped.keys())
        if expected_tiers is not None:
            tier_ids.update(expected_tiers)

        profiles_by_tier: dict[int, TierNormProfile] = {}
        for tid in sorted(tier_ids):
            profiles_by_tier[tid] = self.build_tier_profile(
                tier_id=tid,
                tier_samples=grouped.get(tid, ()),
                config=cfg,
            )

        if not samples:
            return (), tuple(profiles_by_tier[tid] for tid in sorted(profiles_by_tier))

        global_wb = compute_shifted_channel_moment(
            [s.wet_bulb_c for s in samples],
            min_spread_eps=cfg.min_spread_eps,
            quant_scale=cfg.quant_scale,
        )
        global_ml = compute_shifted_channel_moment(
            [s.mass_loss_g for s in samples],
            min_spread_eps=cfg.min_spread_eps,
            quant_scale=cfg.quant_scale,
        )
        global_af = compute_shifted_channel_moment(
            [s.airflow_mps for s in samples],
            min_spread_eps=cfg.min_spread_eps,
            quant_scale=cfg.quant_scale,
        )

        heat_weights = compute_stable_heat_weights(
            [s.wet_bulb_c for s in samples],
            heat_reference_c=cfg.heat_reference_c,
            heat_scale_c=cfg.heat_scale_c,
        )

        normalized: list[NormalizedTraySample] = []
        for sample, h_weight in zip(samples, heat_weights):
            profile = profiles_by_tier[sample.tier_id]
            wb_m = global_wb if profile.wet_bulb.degenerate else profile.wet_bulb
            ml_m = global_ml if profile.mass_loss.degenerate else profile.mass_loss
            af_m = global_af if profile.airflow.degenerate else profile.airflow

            z_wb = _safe_z_score(sample.wet_bulb_c, wb_m, cfg.clip_z_abs)
            z_ml = _safe_z_score(sample.mass_loss_g, ml_m, cfg.clip_z_abs)
            z_af = _safe_z_score(sample.airflow_mps, af_m, cfg.clip_z_abs)

            normalized.append(
                NormalizedTraySample(
                    source=sample,
                    z_wet_bulb=z_wb,
                    z_mass_loss=z_ml,
                    z_airflow=z_af,
                    confidence_weight=h_weight,
                    thermal_margin_c=cfg.heat_reference_c - sample.wet_bulb_c,
                )
            )

        ordered_profiles = tuple(
            profiles_by_tier[tid] for tid in sorted(profiles_by_tier.keys())
        )
        return tuple(normalized), ordered_profiles
