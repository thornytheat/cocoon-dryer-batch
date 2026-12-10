"""Typed contracts for offset-shifted moisture curve normalization."""

from __future__ import annotations

from dataclasses import dataclass

from ..tray_lot_ingest.contracts import TraySample


@dataclass(frozen=True, slots=True)
class NormConfig:
    """Configuration for channel standardization and extreme-heat weighting."""

    min_spread_eps: float = 1e-9
    heat_reference_c: float = 65.0
    heat_scale_c: float = 8.0
    clip_z_abs: float = 12.0
    quant_scale: int = 1_000_000

    def validate(self) -> None:
        """Validate numeric thresholds."""
        if self.min_spread_eps <= 0.0:
            raise ValueError("min_spread_eps must be positive")
        if self.heat_scale_c <= 0.0:
            raise ValueError("heat_scale_c must be positive")
        if self.clip_z_abs <= 0.0:
            raise ValueError("clip_z_abs must be positive")
        if self.quant_scale <= 0:
            raise ValueError("quant_scale must be positive")


@dataclass(frozen=True, slots=True)
class ChannelMoment:
    """Order-invariant centered moments for one physical drying telemetry channel."""

    count: int
    anchor: float
    mean: float
    variance: float
    stddev: float
    min_val: float
    max_val: float
    degenerate: bool


@dataclass(frozen=True, slots=True)
class TierNormProfile:
    """Per-tier summary of channel moments with empty-tier safety flag."""

    tier_id: int
    sample_count: int
    wet_bulb: ChannelMoment
    mass_loss: ChannelMoment
    airflow: ChannelMoment
    empty_tier: bool


@dataclass(frozen=True, slots=True)
class NormalizedTraySample:
    """Standardized tray frame carrying safe z-scores and confidence weight."""

    source: TraySample
    z_wet_bulb: float
    z_mass_loss: float
    z_airflow: float
    confidence_weight: float
    thermal_margin_c: float

    def max_abs_z(self) -> float:
        """Return maximum absolute standardized deviation across channels."""
        return max(abs(self.z_wet_bulb), abs(self.z_mass_loss), abs(self.z_airflow))
