"""Typed contracts for scorch hotspot attenuation, quarantine, and profile checks."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ..moisture_curve_norm.contracts import NormalizedTraySample


@dataclass(frozen=True, slots=True)
class ScorchGuardPolicy:
    """Safety thresholds for drying-profile freshness and scorch outlier gating."""

    expected_profile_rev: int = 1
    max_safe_wet_bulb_c: float = 95.0
    z_attenuation_start: float = 2.5
    z_quarantine_cutoff: float = 5.0
    score_scale: float = 6.0
    max_quarantine_ratio: float = 0.5

    def validate(self) -> None:
        """Ensure threshold ordering and numeric ranges are valid."""
        if self.expected_profile_rev < 1:
            raise ValueError("expected_profile_rev must be >= 1")
        if self.z_attenuation_start <= 0.0:
            raise ValueError("z_attenuation_start must be positive")
        if self.z_quarantine_cutoff <= self.z_attenuation_start:
            raise ValueError("z_quarantine_cutoff must exceed z_attenuation_start")
        if self.score_scale <= 0.0:
            raise ValueError("score_scale must be positive")
        if not (0.0 < self.max_quarantine_ratio <= 1.0):
            raise ValueError("max_quarantine_ratio must be in (0, 1]")


@dataclass(frozen=True, slots=True)
class TrayGuardDecision:
    """Per-tray audit decision emitted by the scorch drift guard."""

    lot_id: str
    tier_id: int
    tray_index: int
    action: str
    attenuation_factor: float
    risk_score: float
    norm_risk_prob: float
    reason: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize tray guard decision for API and ledger auditing."""
        return {
            "lot_id": self.lot_id,
            "tier_id": self.tier_id,
            "tray_index": self.tray_index,
            "action": self.action,
            "attenuation_factor": self.attenuation_factor,
            "risk_score": self.risk_score,
            "norm_risk_prob": self.norm_risk_prob,
            "reason": self.reason,
        }


@dataclass(frozen=True, slots=True)
class ScorchGuardReport:
    """Batch-level result after profile validation, attenuation, and quarantine."""

    batch_key: str
    accepted_samples: tuple[NormalizedTraySample, ...]
    quarantined_samples: tuple[NormalizedTraySample, ...]
    stale_profile_count: int
    attenuated_count: int
    quarantined_count: int
    quarantine_ratio: float
    batch_halted: bool
    decisions: tuple[TrayGuardDecision, ...]
