"""Typed contracts for Fraction-backed quantized oven zone reduction."""

from __future__ import annotations

from dataclasses import dataclass
from fractions import Fraction
from typing import Any


@dataclass(frozen=True, slots=True)
class ReductionScaleConfig:
    """Fixed-point rational quantization parameters for zone tree reduction."""

    quant_scale: int = 1_000_000

    def validate(self) -> None:
        """Ensure quantization denominator is strictly positive."""
        if self.quant_scale <= 0:
            raise ValueError("quant_scale must be strictly positive")


@dataclass(frozen=True, slots=True)
class QuantizedZoneSummary:
    """Exact rational accumulator for a single vertical oven drying tier."""

    zone_id: int
    active_count: int
    weight_sum: Fraction
    wet_bulb_weighted_sum: Fraction
    mass_loss_weighted_sum: Fraction
    airflow_weighted_sum: Fraction
    z_energy_sum: Fraction

    def to_dict(self) -> dict[str, Any]:
        """Serialize exact rational numerators and denominators to JSON."""
        return {
            "zone_id": self.zone_id,
            "active_count": self.active_count,
            "weight_sum": [self.weight_sum.numerator, self.weight_sum.denominator],
            "wet_bulb_weighted_sum": [
                self.wet_bulb_weighted_sum.numerator,
                self.wet_bulb_weighted_sum.denominator,
            ],
            "mass_loss_weighted_sum": [
                self.mass_loss_weighted_sum.numerator,
                self.mass_loss_weighted_sum.denominator,
            ],
            "airflow_weighted_sum": [
                self.airflow_weighted_sum.numerator,
                self.airflow_weighted_sum.denominator,
            ],
            "z_energy_sum": [
                self.z_energy_sum.numerator,
                self.z_energy_sum.denominator,
            ],
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> QuantizedZoneSummary:
        """Reconstruct exact rational zone summary from JSON dictionary."""
        return cls(
            zone_id=int(payload["zone_id"]),
            active_count=int(payload["active_count"]),
            weight_sum=Fraction(int(payload["weight_sum"][0]), int(payload["weight_sum"][1])),
            wet_bulb_weighted_sum=Fraction(
                int(payload["wet_bulb_weighted_sum"][0]),
                int(payload["wet_bulb_weighted_sum"][1]),
            ),
            mass_loss_weighted_sum=Fraction(
                int(payload["mass_loss_weighted_sum"][0]),
                int(payload["mass_loss_weighted_sum"][1]),
            ),
            airflow_weighted_sum=Fraction(
                int(payload["airflow_weighted_sum"][0]),
                int(payload["airflow_weighted_sum"][1]),
            ),
            z_energy_sum=Fraction(
                int(payload["z_energy_sum"][0]),
                int(payload["z_energy_sum"][1]),
            ),
        )


@dataclass(frozen=True, slots=True)
class OvenReductionResult:
    """Global multi-tier reduction output with exact rational totals and digest."""

    total_active: int
    total_weight_exact: Fraction
    wet_bulb_weighted_exact: Fraction
    mass_loss_weighted_exact: Fraction
    airflow_weighted_exact: Fraction
    z_energy_exact: Fraction
    total_weight: float
    mean_wet_bulb_c: float
    mean_mass_loss_g: float
    mean_airflow_mps: float
    mean_z_energy: float
    zone_summaries: tuple[QuantizedZoneSummary, ...]
    exact_digest: str

    def to_summary_dict(self) -> dict[str, Any]:
        """Serialize concise float and exact-digest view for API responses."""
        return {
            "total_active": self.total_active,
            "total_weight": self.total_weight,
            "mean_wet_bulb_c": self.mean_wet_bulb_c,
            "mean_mass_loss_g": self.mean_mass_loss_g,
            "mean_airflow_mps": self.mean_airflow_mps,
            "mean_z_energy": self.mean_z_energy,
            "zone_count": len(self.zone_summaries),
            "exact_digest": self.exact_digest,
        }
