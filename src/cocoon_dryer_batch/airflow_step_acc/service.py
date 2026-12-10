"""Micro-batch weight accumulation with norm clipping, decay, and revision fencing."""

from __future__ import annotations

import math
from fractions import Fraction
from typing import Sequence

from ..oven_zone_reduce.contracts import OvenReductionResult
from .contracts import AccumStepReceipt, DryingWeightState, StepAccConfig


def initial_weight_state(
    weights: tuple[float, float, float] = (1.0, 1.0, 1.0),
    revision: int = 0,
    step_count: int = 0,
) -> DryingWeightState:
    zero = Fraction(0, 1)
    return DryingWeightState(
        revision=revision, step_count=step_count, weights=weights,
        accum_grad_exact=(zero, zero, zero), accum_mass_exact=zero,
        accum_micro_steps=0, last_grad_norm=0.0, was_clipped=False,
    )


def compute_decayed_lr(step_count: int, base_lr: float, decay_rate: float) -> float:
    if step_count < 0:
        raise ValueError("step_count must be non-negative")
    return base_lr / (1.0 + decay_rate * step_count)


def compute_l2_norm(vector: Sequence[float]) -> float:
    if not vector:
        return 0.0
    max_abs = max(abs(x) for x in vector)
    if max_abs == 0.0:
        return 0.0
    return max_abs * math.sqrt(math.fsum((x / max_abs) ** 2 for x in vector))


def _exact_target(value: float, quant_scale: int) -> Fraction:
    return Fraction(round(value * quant_scale), quant_scale)


def _compute_weighted_residual_exact(
    reduction: OvenReductionResult, config: StepAccConfig
) -> tuple[Fraction, Fraction, Fraction]:
    mass = reduction.total_weight_exact
    t_wb = _exact_target(config.target_wet_bulb_c, config.quant_scale)
    t_ml = _exact_target(config.target_mass_loss_g, config.quant_scale)
    t_af = _exact_target(config.target_airflow_mps, config.quant_scale)
    return (
        reduction.wet_bulb_weighted_exact - mass * t_wb,
        reduction.mass_loss_weighted_exact - mass * t_ml,
        reduction.airflow_weighted_exact - mass * t_af,
    )


class AirflowStepAccService:
    """Accumulates micro-batch drying residuals with strict revision fencing."""

    def accumulate_micro_reduction(
        self, state: DryingWeightState, reduction: OvenReductionResult,
        expected_revision: int, config: StepAccConfig | None = None,
    ) -> AccumStepReceipt:
        cfg = config or StepAccConfig()
        cfg.validate()
        if expected_revision != state.revision:
            return AccumStepReceipt(False, "stale_revision", state.revision, 0.0, 0.0, 0.0, False, state)
        if reduction.total_active <= 0 or reduction.total_weight_exact <= 0:
            return AccumStepReceipt(True, "empty_micro_batch_noop", state.revision, 0.0, 0.0, 0.0, False, state)

        g_wb, g_ml, g_af = _compute_weighted_residual_exact(reduction, cfg)
        next_grad = (
            state.accum_grad_exact[0] + g_wb,
            state.accum_grad_exact[1] + g_ml,
            state.accum_grad_exact[2] + g_af,
        )
        next_state = DryingWeightState(
            state.revision, state.step_count, state.weights, next_grad,
            state.accum_mass_exact + reduction.total_weight_exact,
            state.accum_micro_steps + 1, state.last_grad_norm, state.was_clipped,
        )
        return AccumStepReceipt(True, "accumulated", next_state.revision, 0.0, 0.0, 0.0, False, next_state)

    def flush_step(
        self, state: DryingWeightState, expected_revision: int, config: StepAccConfig | None = None
    ) -> AccumStepReceipt:
        cfg = config or StepAccConfig()
        cfg.validate()
        if expected_revision != state.revision:
            return AccumStepReceipt(False, "stale_revision", state.revision, 0.0, 0.0, 0.0, False, state)
        if state.accum_mass_exact <= 0 or state.accum_micro_steps <= 0:
            return AccumStepReceipt(False, "empty_accumulator", state.revision, 0.0, 0.0, 0.0, False, state)

        mean_grad = tuple(float(g / state.accum_mass_exact) for g in state.accum_grad_exact)
        raw_norm = compute_l2_norm(mean_grad)
        was_clipped = raw_norm > cfg.max_grad_norm
        if was_clipped and raw_norm > 0.0:
            scale = cfg.max_grad_norm / raw_norm
            clipped = (mean_grad[0] * scale, mean_grad[1] * scale, mean_grad[2] * scale)
            clipped_norm = cfg.max_grad_norm
        else:
            clipped = (mean_grad[0], mean_grad[1], mean_grad[2])
            clipped_norm = raw_norm

        lr = compute_decayed_lr(state.step_count, cfg.base_lr, cfg.decay_rate)
        new_weights = (
            round(state.weights[0] - lr * clipped[0], 10),
            round(state.weights[1] - lr * clipped[1], 10),
            round(state.weights[2] - lr * clipped[2], 10),
        )
        zero = Fraction(0, 1)
        next_state = DryingWeightState(
            state.revision + 1, state.step_count + 1, new_weights,
            (zero, zero, zero), zero, 0, clipped_norm, was_clipped,
        )
        return AccumStepReceipt(True, "flushed", next_state.revision, lr, raw_norm, clipped_norm, was_clipped, next_state)

    def apply_micro_batches(
        self, state: DryingWeightState, reductions: Sequence[OvenReductionResult],
        expected_revision: int, config: StepAccConfig | None = None,
    ) -> AccumStepReceipt:
        current = state
        for red in reductions:
            rec = self.accumulate_micro_reduction(current, red, expected_revision, config=config)
            if not rec.accepted:
                return rec
            current = rec.state
        return self.flush_step(current, expected_revision, config=config)

    def isolate_on_rollback(
        self, restored_revision: int, restored_step_count: int, restored_weights: tuple[float, float, float]
    ) -> DryingWeightState:
        return initial_weight_state(restored_weights, restored_revision, restored_step_count)

    def preview_pending_gradient(
        self,
        state: DryingWeightState,
        config: StepAccConfig | None = None,
    ) -> dict[str, object]:
        """Inspect buffered micro-batch mean gradient and clipping forecast without mutating state."""
        cfg = config or StepAccConfig()
        cfg.validate()
        if state.accum_mass_exact <= 0 or state.accum_micro_steps <= 0:
            return {
                "has_pending": False,
                "micro_steps": 0,
                "accum_mass": 0.0,
                "mean_grad": [0.0, 0.0, 0.0],
                "raw_norm": 0.0,
                "would_clip": False,
                "next_lr": compute_decayed_lr(state.step_count, cfg.base_lr, cfg.decay_rate),
            }
        mean_grad = [float(g / state.accum_mass_exact) for g in state.accum_grad_exact]
        raw_norm = compute_l2_norm(mean_grad)
        return {
            "has_pending": True,
            "micro_steps": state.accum_micro_steps,
            "accum_mass": float(state.accum_mass_exact),
            "mean_grad": mean_grad,
            "raw_norm": raw_norm,
            "would_clip": raw_norm > cfg.max_grad_norm,
            "next_lr": compute_decayed_lr(state.step_count, cfg.base_lr, cfg.decay_rate),
        }

    def estimate_stage_drive(
        self,
        state: DryingWeightState,
        reduction: OvenReductionResult,
        config: StepAccConfig | None = None,
    ) -> dict[str, float]:
        """Compute weighted drying-room drive telemetry relative to target curve."""
        cfg = config or StepAccConfig()
        cfg.validate()
        if reduction.total_active <= 0:
            return {
                "wet_bulb_delta": 0.0,
                "mass_loss_delta": 0.0,
                "airflow_delta": 0.0,
                "weighted_drive": 0.0,
            }
        d_wb = reduction.mean_wet_bulb_c - cfg.target_wet_bulb_c
        d_ml = reduction.mean_mass_loss_g - cfg.target_mass_loss_g
        d_af = reduction.mean_airflow_mps - cfg.target_airflow_mps
        drive = (
            state.weights[0] * d_wb
            + state.weights[1] * d_ml
            + state.weights[2] * d_af
        )
        return {
            "wet_bulb_delta": round(d_wb, 6),
            "mass_loss_delta": round(d_ml, 6),
            "airflow_delta": round(d_af, 6),
            "weighted_drive": round(drive, 6),
        }

    def replay_from_genesis(
        self,
        step_batches: Sequence[Sequence[OvenReductionResult]],
        config: StepAccConfig | None = None,
        initial_weights: tuple[float, float, float] = (1.0, 1.0, 1.0),
    ) -> DryingWeightState:
        """Deterministically replay a sequence of micro-batch steps from revision 0."""
        cfg = config or StepAccConfig()
        cfg.validate()
        state = initial_weight_state(weights=initial_weights, revision=0, step_count=0)
        for micro_seq in step_batches:
            receipt = self.apply_micro_batches(
                state=state,
                reductions=micro_seq,
                expected_revision=state.revision,
                config=cfg,
            )
            if receipt.accepted:
                state = receipt.state
        return state
