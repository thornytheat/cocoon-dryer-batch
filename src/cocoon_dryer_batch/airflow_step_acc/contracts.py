"""Typed contracts for micro-batch drying-curve weight accumulation."""

from __future__ import annotations

from dataclasses import dataclass
from fractions import Fraction
from typing import Any


@dataclass(frozen=True, slots=True)
class StepAccConfig:
    """Hyperparameters for clipped, decayed micro-batch drying weight updates."""

    base_lr: float = 0.05
    decay_rate: float = 0.15
    max_grad_norm: float = 1.5
    target_wet_bulb_c: float = 62.0
    target_mass_loss_g: float = 18.0
    target_airflow_mps: float = 1.8
    quant_scale: int = 1_000_000

    def validate(self) -> None:
        """Ensure step-size, decay, and clipping limits are valid."""
        if self.base_lr <= 0.0:
            raise ValueError("base_lr must be positive")
        if self.decay_rate < 0.0:
            raise ValueError("decay_rate must be non-negative")
        if self.max_grad_norm <= 0.0:
            raise ValueError("max_grad_norm must be positive")
        if self.quant_scale <= 0:
            raise ValueError("quant_scale must be positive")


@dataclass(frozen=True, slots=True)
class DryingWeightState:
    """Revision-fenced drying-curve weights and exact pending micro-batch buffer."""

    revision: int
    step_count: int
    weights: tuple[float, float, float]
    accum_grad_exact: tuple[Fraction, Fraction, Fraction]
    accum_mass_exact: Fraction
    accum_micro_steps: int
    last_grad_norm: float
    was_clipped: bool

    def has_pending_accum(self) -> bool:
        """Return True when micro-batch gradients are buffered awaiting flush."""
        return self.accum_micro_steps > 0 or self.accum_mass_exact > 0

    def to_dict(self) -> dict[str, Any]:
        """Export lightweight JSON view of weight state."""
        return {
            "revision": self.revision,
            "step_count": self.step_count,
            "weights": list(self.weights),
            "accum_micro_steps": self.accum_micro_steps,
            "accum_mass": float(self.accum_mass_exact),
            "last_grad_norm": self.last_grad_norm,
            "was_clipped": self.was_clipped,
        }


@dataclass(frozen=True, slots=True)
class AccumStepReceipt:
    """Outcome receipt for micro-batch accumulation or step flush."""

    accepted: bool
    reason: str
    revision: int
    applied_lr: float
    raw_grad_norm: float
    clipped_grad_norm: float
    was_clipped: bool
    state: DryingWeightState
