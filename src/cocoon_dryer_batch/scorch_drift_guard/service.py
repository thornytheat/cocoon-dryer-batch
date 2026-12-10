"""Scorch outlier attenuation, quarantine gating, and extreme-score normalization."""

from __future__ import annotations

import math
from typing import Sequence

from ..moisture_curve_norm.contracts import NormalizedTraySample
from ..tray_lot_ingest.contracts import TraySample
from .contracts import (
    ScorchGuardPolicy,
    ScorchGuardReport,
    TrayGuardDecision,
)

_EXP_LOWER_BOUND = -700.0


def compute_raw_scorch_score(
    sample: NormalizedTraySample,
    policy: ScorchGuardPolicy,
) -> float:
    """Compute unbounded hotspot risk score from thermal excess and z-deviations."""
    thermal_excess = max(0.0, sample.source.wet_bulb_c - policy.max_safe_wet_bulb_c)
    max_z = sample.max_abs_z()
    low_airflow_penalty = max(0.0, 0.5 - sample.source.airflow_mps) * 4.0
    return thermal_excess * 1.5 + max_z * 2.0 + low_airflow_penalty


def normalize_extreme_scores(
    raw_scores: Sequence[float],
    score_scale: float = 6.0,
) -> tuple[float, ...]:
    """Normalize arbitrary-magnitude scores into finite probabilities summing to 1.

    Uses max-shifted exponential rescaling with lower-tail clamping so extreme
    positive or negative scores never raise OverflowError or collapse to NaN.
    """
    n = len(raw_scores)
    if n == 0:
        return ()
    if n == 1:
        return (1.0,)

    scaled = [score / score_scale for score in raw_scores]
    max_s = max(scaled)
    weights = [
        math.exp(max(val - max_s, _EXP_LOWER_BOUND))
        for val in scaled
    ]
    total = math.fsum(weights)
    if total <= 0.0 or not math.isfinite(total):
        uniform = 1.0 / n
        return tuple(uniform for _ in range(n))
    return tuple(w / total for w in weights)


def _attenuate_sample(
    sample: NormalizedTraySample,
    factor: float,
) -> NormalizedTraySample:
    """Scale effective tray mass and confidence weight for soft outliers."""
    src = sample.source
    attenuated_source = TraySample(
        lot_id=src.lot_id,
        tier_id=src.tier_id,
        tray_index=src.tray_index,
        stage_ts=src.stage_ts,
        wet_bulb_c=src.wet_bulb_c,
        mass_loss_g=src.mass_loss_g,
        airflow_mps=src.airflow_mps,
        weight_kg=round(src.weight_kg * factor, 6),
        is_padding=src.is_padding,
        sensor_ok=src.sensor_ok,
        profile_rev=src.profile_rev,
    )
    return NormalizedTraySample(
        source=attenuated_source,
        z_wet_bulb=sample.z_wet_bulb * factor,
        z_mass_loss=sample.z_mass_loss * factor,
        z_airflow=sample.z_airflow * factor,
        confidence_weight=sample.confidence_weight * factor,
        thermal_margin_c=sample.thermal_margin_c,
    )


class ScorchDriftGuardService:
    """Enforces profile freshness, outlier attenuation, and scorch quarantine."""

    def evaluate_batch(
        self,
        batch_key: str,
        samples: Sequence[NormalizedTraySample],
        policy: ScorchGuardPolicy | None = None,
    ) -> ScorchGuardReport:
        """Screen normalized tray frames for stale profiles and scorch hotspots."""
        cfg = policy or ScorchGuardPolicy()
        cfg.validate()

        if not samples:
            return ScorchGuardReport(
                batch_key=batch_key,
                accepted_samples=(),
                quarantined_samples=(),
                stale_profile_count=0,
                attenuated_count=0,
                quarantined_count=0,
                quarantine_ratio=0.0,
                batch_halted=False,
                decisions=(),
            )

        raw_scores = [compute_raw_scorch_score(item, cfg) for item in samples]
        norm_probs = normalize_extreme_scores(raw_scores, score_scale=cfg.score_scale)

        accepted: list[NormalizedTraySample] = []
        quarantined: list[NormalizedTraySample] = []
        decisions: list[TrayGuardDecision] = []
        stale_count = 0
        attenuated_count = 0

        for item, risk_score, risk_prob in zip(samples, raw_scores, norm_probs):
            src = item.source
            if src.profile_rev != cfg.expected_profile_rev:
                stale_count += 1
                quarantined.append(item)
                decisions.append(
                    TrayGuardDecision(
                        lot_id=src.lot_id,
                        tier_id=src.tier_id,
                        tray_index=src.tray_index,
                        action="reject_stale_profile",
                        attenuation_factor=0.0,
                        risk_score=risk_score,
                        norm_risk_prob=risk_prob,
                        reason=(
                            f"profile_rev={src.profile_rev} != "
                            f"expected={cfg.expected_profile_rev}"
                        ),
                    )
                )
                continue

            max_z = item.max_abs_z()
            is_scorch_temp = src.wet_bulb_c >= cfg.max_safe_wet_bulb_c
            is_extreme_z = max_z >= cfg.z_quarantine_cutoff

            if is_scorch_temp or is_extreme_z:
                quarantined.append(item)
                reason = (
                    "wet_bulb_scorch_limit"
                    if is_scorch_temp
                    else "extreme_standardized_drift"
                )
                decisions.append(
                    TrayGuardDecision(
                        lot_id=src.lot_id,
                        tier_id=src.tier_id,
                        tray_index=src.tray_index,
                        action="quarantine",
                        attenuation_factor=0.0,
                        risk_score=risk_score,
                        norm_risk_prob=risk_prob,
                        reason=reason,
                    )
                )
                continue

            if max_z >= cfg.z_attenuation_start:
                factor = max(0.15, min(1.0, cfg.z_attenuation_start / max_z))
                attenuated_count += 1
                accepted.append(_attenuate_sample(item, factor))
                decisions.append(
                    TrayGuardDecision(
                        lot_id=src.lot_id,
                        tier_id=src.tier_id,
                        tray_index=src.tray_index,
                        action="attenuate",
                        attenuation_factor=factor,
                        risk_score=risk_score,
                        norm_risk_prob=risk_prob,
                        reason="moderate_hotspot_drift",
                    )
                )
                continue

            accepted.append(item)
            decisions.append(
                TrayGuardDecision(
                    lot_id=src.lot_id,
                    tier_id=src.tier_id,
                    tray_index=src.tray_index,
                    action="pass",
                    attenuation_factor=1.0,
                    risk_score=risk_score,
                    norm_risk_prob=risk_prob,
                    reason="nominal",
                )
            )

        quarantined_count = len(quarantined)
        ratio = quarantined_count / len(samples)
        batch_halted = ratio > cfg.max_quarantine_ratio

        return ScorchGuardReport(
            batch_key=batch_key,
            accepted_samples=tuple(accepted),
            quarantined_samples=tuple(quarantined),
            stale_profile_count=stale_count,
            attenuated_count=attenuated_count,
            quarantined_count=quarantined_count,
            quarantine_ratio=ratio,
            batch_halted=batch_halted,
            decisions=tuple(decisions),
        )
